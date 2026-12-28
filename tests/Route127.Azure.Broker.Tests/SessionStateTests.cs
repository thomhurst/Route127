using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

public class SessionStateTests
{
    private const int MaxSize = 256 * 1024;

    [Test]
    public async Task State_is_copied_survives_the_lock_and_differs_from_empty()
    {
        var fixture = new SessionFixture();
        var held = fixture.Accept();
        await Assert.That(fixture.Sessions.GetState("session", held)).IsEqualTo(new SessionStateResult(default, null));

        byte[] bytes = [1, 2, 3];
        BrokerFixture.Require(fixture.Sessions.SetState("session", bytes, held));
        bytes[0] = 9;
        held.Release();
        await Assert.That(fixture.Sessions.Count).IsEqualTo(1);

        held = fixture.Accept();
        await Assert.That(string.Join(',', fixture.Sessions.GetState("session", held).State!.Value.ToArray())).IsEqualTo("1,2,3");

        BrokerFixture.Require(fixture.Sessions.SetState("session", ReadOnlyMemory<byte>.Empty, held));
        await Assert.That(fixture.Sessions.GetState("session").State!.Value.Length).IsEqualTo(0);
        held.Release();
        await Assert.That(fixture.Sessions.Count).IsEqualTo(1);

        held = fixture.Accept();
        BrokerFixture.Require(fixture.Sessions.SetState("session", null, held));
        await Assert.That(fixture.Sessions.GetState("session").State).IsNull();
        held.Release();
        await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
    }

    [Test]
    public async Task State_needs_a_locked_session()
    {
        var fixture = new SessionFixture();
        fixture.Send();

        await Assert.That(fixture.Sessions.GetState("session").Error.Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Sessions.SetState("session", new byte[1]).Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        await Assert.That(fixture.Sessions.SetState("unknown", new byte[1]).Code).IsEqualTo(BrokerErrorCode.SessionLockLost);
        fixture.Accept();
        await Assert.That(fixture.Sessions.SetState("session", new byte[1]).IsSuccess).IsTrue();
        await Assert.That(fixture.Sessions.GetState("session").State!.Value.Length).IsEqualTo(1);
    }

    [Test]
    public async Task State_can_be_as_large_as_a_message()
    {
        var fixture = new SessionFixture();
        var held = fixture.Accept();

        await Assert.That(fixture.Sessions.SetState("session", new byte[MaxSize], held).IsSuccess).IsTrue();
        await Assert.That(fixture.Sessions.SetState("session", new byte[MaxSize + 1], held).Code).IsEqualTo(BrokerErrorCode.MessageSizeExceeded);
        await Assert.That(fixture.Sessions.GetState("session", held).State!.Value.Length).IsEqualTo(MaxSize);
    }

    // Azure allows 100 MB in the Premium tier. Our own choice is in docs/compatibility.md.
    [Test]
    public async Task State_has_at_most_1_MB_when_messages_can_be_larger()
    {
        const int Limit = 1024 * 1024;
        var broker = new Broker(
            new BrokerClocks(TimeProvider.System, TimeProvider.System), BrokerFixture.CreateRewriter(), new FakeMessagePropertyReaderFactory(),
            BrokerFixture.CreateRuleCompiler(), tier: NamespaceTier.Premium);
        BrokerFixture.Require(broker.Namespace.CreateQueue(
            new QueueDescription("queue") { RequiresSession = true, MaxMessageSizeInKilobytes = 102_400 }).Error);
        await Assert.That(broker.TryGetEntity("queue", out var queue)).IsTrue();
        var sessions = queue!.Sessions!;
        var held = BrokerFixture.Require(await sessions.AcceptAsync("a", TimeSpan.Zero, CancellationToken.None));

        await Assert.That(sessions.SetState("a", new byte[Limit], held).IsSuccess).IsTrue();
        var refused = sessions.SetState("a", new byte[Limit + 1], held);

        await Assert.That(refused.Code).IsEqualTo(BrokerErrorCode.MessageSizeExceeded);
        await Assert.That(refused.Detail).Contains($"at most {Limit} bytes");
        broker.Close();
    }

    [Test]
    public async Task Subscription_uses_the_size_limit_of_its_topic()
    {
        var fixture = new BrokerFixture();
        BrokerFixture.Require(fixture.Namespace.CreateTopic(new TopicDescription("topic") { MaxMessageSizeInKilobytes = 1 }));
        BrokerFixture.Require(fixture.Namespace.CreateSubscription(
            new SubscriptionDescription("topic", "sub") { RequiresSession = true }, defaultRule: null));
        var sessions = fixture.GetEntity("topic/Subscriptions/sub").Sessions!;
        var held = BrokerFixture.Require(await sessions.AcceptAsync("a", TimeSpan.Zero, CancellationToken.None));

        await Assert.That(sessions.SetState("a", new byte[1025], held).Code).IsEqualTo(BrokerErrorCode.MessageSizeExceeded);
        BrokerFixture.Require(fixture.Namespace.UpdateTopic(new TopicDescription("topic") { MaxMessageSizeInKilobytes = 2 }));
        await Assert.That(sessions.SetState("a", new byte[1025], held).IsSuccess).IsTrue();
    }

    [Test]
    public async Task State_in_a_transaction_of_another_implementation_is_refused_and_not_changed()
    {
        var fixture = new SessionFixture();
        var held = fixture.Accept();

        var result = fixture.Sessions.SetState("session", new byte[1], held, new FakeTransactionManager().Begin(new object()).Value!);

        await Assert.That(result.Code).IsEqualTo(BrokerErrorCode.TransactionUnknown);
        await Assert.That(fixture.Sessions.GetState("session", held).State).IsNull();
    }

    [Test]
    public async Task List_returns_sessions_with_messages_or_state_in_ordinal_order()
    {
        var fixture = new SessionFixture();
        foreach (var id in new[] { "b", "a", "B", "" })
        {
            fixture.Send(id);
        }

        var state = fixture.Accept("c");
        BrokerFixture.Require(fixture.Sessions.SetState("c", new byte[1], state));
        fixture.Accept("only-locked");
        fixture.Receive(fixture.Accept("a"), credit: 1);

        await Assert.That(string.Join('|', fixture.List())).IsEqualTo("|B|a|b|c");
        await Assert.That(string.Join('|', fixture.List(skip: 1, top: 2))).IsEqualTo("B|a");
        await Assert.That(fixture.List(skip: 5)).IsEmpty();
    }

    [Test]
    public async Task List_with_a_time_returns_sessions_whose_state_changed_after_it()
    {
        var fixture = new SessionFixture();
        fixture.Send("messages");
        fixture.Accept("old");
        fixture.Accept("new");
        fixture.Accept("cleared");
        BrokerFixture.Require(fixture.Sessions.SetState("old", new byte[1]));
        var time = fixture.Clock.GetUtcNow();
        fixture.Clock.Advance(TimeSpan.FromSeconds(1));
        BrokerFixture.Require(fixture.Sessions.SetState("new", new byte[1]));
        BrokerFixture.Require(fixture.Sessions.SetState("cleared", null));

        await Assert.That(string.Join('|', fixture.List(time))).IsEqualTo("cleared|new");
        await Assert.That(string.Join('|', fixture.List(DateTimeOffset.MinValue))).IsEqualTo("cleared|new|old");
        await Assert.That(fixture.List(fixture.Clock.GetUtcNow())).IsEmpty();
    }
}

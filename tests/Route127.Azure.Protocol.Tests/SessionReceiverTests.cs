using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Sessions;
using Route127.Testing;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Links that receive from a session. SessionLinkTests in Route127.Amqp.ProtocolTests has the bytes on the wire.</summary>
public class SessionReceiverTests
{
    private const string Filter = "com.microsoft:session-filter";
    private static readonly Guid LockToken = Guid.Parse("00112233-4455-6677-8899-aabbccddeeff");

    private readonly EntityLinkFixture _fixture = new();
    private readonly FakeTimeProvider _connectionClock = new();
    private readonly FakeSessionManager _sessions;
    private readonly FakeMessageEntity _entity;

    public SessionReceiverTests()
    {
        _sessions = new FakeSessionManager(_connectionClock) { LockedUntil = DateTimeOffset.UnixEpoch };
        _entity = _fixture.Broker.Add(new FakeMessageEntity("sessions", sessions: _sessions));
    }

    [Test]
    [Arguments(SenderSettleMode.Settled, ReceiveMode.ReceiveAndDelete)]
    [Arguments(SenderSettleMode.Mixed, ReceiveMode.PeekLock)]
    public async Task Consumer_gets_the_lock_and_the_receive_mode(SenderSettleMode settleMode, ReceiveMode expected)
    {
        await AttachAsync(new FakeAmqpLink(), "s", mode: settleMode);

        var options = _entity.Consumers.Single().Options;
        await Assert.That(options.Mode).IsEqualTo(expected);
        await Assert.That(options.Session?.SessionId).IsEqualTo("s");
    }

    [Test]
    public async Task End_of_the_link_closes_the_consumer_and_then_releases_the_session()
    {
        var link = new FakeAmqpLink();
        var result = await AttachAsync(link, "s");
        await Assert.That(_fixture.Resolver.SessionLinkCount).IsEqualTo(1);

        result.Outgoing!.OnDetached();

        await Assert.That(_entity.Consumers.Single().IsClosed).IsTrue();
        await Assert.That(await CanAcceptAsync("s")).IsTrue();
        await Assert.That(_fixture.Resolver.SessionLinkCount).IsEqualTo(0);
        await Assert.That(link.IsDetached).IsFalse();
    }

    [Test]
    public async Task Error_of_the_consumer_releases_the_session()
    {
        _entity.Error = new BrokerError(BrokerErrorCode.EntityDisabled);

        var result = await AttachAsync(new FakeAmqpLink(), "s");

        await Assert.That(result.Refusal?.Condition).IsEqualTo("com.microsoft:entity-disabled");
        await Assert.That(await CanAcceptAsync("s")).IsTrue();
        await Assert.That(_fixture.Resolver.SessionLinkCount).IsEqualTo(0);
    }

    // The entity can be deleted between the lookup and the end of the wait.
    [Test]
    public async Task Refusal_for_a_deleted_entity_names_the_host_of_the_client()
    {
        _entity.Error = new BrokerError(BrokerErrorCode.EntityNotFound);

        var result = await AttachAsync(new FakeAmqpLink(), "s");

        await Assert.That(result.Refusal?.Description).StartsWith("The messaging entity 'sb://bus.example/sessions' could not be found.");
    }

    [Test]
    public async Task Cancelled_wait_leaves_nothing_behind()
    {
        using var cancellation = new CancellationTokenSource();
        var pending = AttachAsync(new FakeAmqpLink(), sessionId: null, ct: cancellation.Token);
        await Assert.That(pending.IsCompleted).IsFalse();

        await cancellation.CancelAsync();

        await Assert.That(async () => await pending).Throws<OperationCanceledException>();
        await Assert.That(_entity.Consumers).IsEmpty();
        await Assert.That(_fixture.Resolver.SessionLinkCount).IsEqualTo(0);
    }

    [Test]
    [Arguments(OutcomeKind.Accepted)]
    [Arguments(OutcomeKind.Released)]
    [Arguments(OutcomeKind.Modified)]
    [Arguments(OutcomeKind.Rejected)]
    public async Task Every_settlement_names_the_session(OutcomeKind outcome)
    {
        var result = await AttachAsync(new FakeAmqpLink(), "s");

        result.Outgoing!.OnDisposition(1, LockToken.ToByteArray(), new DeliveryOutcome { Kind = outcome });

        await Assert.That(_entity.Settlements.Single().Settlement.SessionId).IsEqualTo("s");
    }

    [Test]
    public async Task Settlement_after_the_lock_was_lost_is_rejected_with_the_session_error()
    {
        var link = new FakeAmqpLink();
        var result = await AttachAsync(link, "s");
        _entity.Error = new BrokerError(BrokerErrorCode.SessionLockLost);

        result.Outgoing!.OnDisposition(1, LockToken.ToByteArray(), new DeliveryOutcome { Kind = OutcomeKind.Accepted });

        var outcome = link.Settlements.Single().Outcome;
        await Assert.That((outcome.Kind, outcome.Error?.Condition)).IsEqualTo((OutcomeKind.Rejected, "com.microsoft:session-lock-lost"));
    }

    [Test]
    public async Task Lost_lock_detaches_the_link()
    {
        var link = new FakeAmqpLink();
        await AttachAsync(link, "s");

        _entity.Consumers.Single().Sink.OnClosed(new BrokerError(BrokerErrorCode.SessionLockLost));

        await Assert.That(link.DetachError?.Condition).IsEqualTo("com.microsoft:session-lock-lost");
    }

    // A second filter could otherwise be ignored, and the receiver would get messages that it did not ask for.
    [Test]
    [Arguments("com.microsoft:session-filter", "apache.org:selector-filter:string")]
    [Arguments("apache.org:selector-filter:string", "com.microsoft:session-filter")]
    [Arguments("com.microsoft:non-exclusive-session-filter", null)]
    public async Task Unsupported_filter_is_refused_also_next_to_a_session_filter(string first, string? second)
    {
        (string, string)[] filters = second is null ? [(first, "40")] : [(first, "40"), (second, "40")];

        var result = await AttachAsync(new FakeAmqpLink(), EntityLinkFixture.Map(filters));

        await Assert.That(result.Refusal?.Condition).IsEqualTo("amqp:not-allowed");

        // .NET looks for this text after the last quotation mark.
        var text = result.Refusal!.Value.Description!;
        await Assert.That(text[(text.LastIndexOf('\'') + 1)..]).StartsWith(" contains invalid filter type.");
        await Assert.That(await CanAcceptAsync("s")).IsTrue();
    }

    // The AMQP specification, part 1, section 1.6.23: a map with two identical keys is invalid.
    [Test]
    public async Task Session_filter_that_occurs_twice_is_refused()
    {
        var filter = EntityLinkFixture.Map((Filter, TestMessage.Text("s")), (Filter, TestMessage.Text("other")));

        var result = await AttachAsync(new FakeAmqpLink(), filter);

        await Assert.That(result.Refusal?.Condition).IsEqualTo("com.microsoft:argument-error");
        await Assert.That(await CanAcceptAsync("s")).IsTrue();
        await Assert.That(await CanAcceptAsync("other")).IsTrue();
    }

    [Test]
    public async Task Long_session_id_comes_back_whole()
    {
        var sessionId = new string('é', 5_000);

        var result = await AttachAsync(new FakeAmqpLink(), sessionId);

        await Assert.That(result.EncodedFilter.ToArray()).IsEquivalentTo(EntityLinkFixture.Map((Filter, TestMessage.Text(sessionId))));
    }

    // Java names a link after its session, so two entities can have links with one name on the same connection.
    [Test]
    public async Task Links_with_one_name_are_told_apart()
    {
        var links = new SessionLinks();
        var other = new FakeMessageEntity("other", sessions: _sessions);
        var connection = _fixture.Client.Connection;
        var first = links.Add(CreateContext("s"), _entity, await AcceptAsync("1"));
        var elsewhere = links.Add(CreateContext("s"), other, await AcceptAsync("2"));
        var second = links.Add(CreateContext("s"), _entity, await AcceptAsync("3"));

        // Each session finds its own link, and any other session finds the latest link.
        await Assert.That(links.Find(connection, _entity, "s"u8, "1")).IsSameReferenceAs(first.Lock);
        await Assert.That(links.Find(connection, _entity, "s"u8, "3")).IsSameReferenceAs(second.Lock);
        await Assert.That(links.Find(connection, _entity, "s"u8, "2")).IsSameReferenceAs(second.Lock);
        await Assert.That(links.Find(connection, other, "s"u8, "2")).IsSameReferenceAs(elsewhere.Lock);
        await Assert.That(links.Find(connection with { ConnectionId = "another" }, _entity, "s"u8, "1")).IsNull();
        await Assert.That(links.Find(connection, _entity, "S"u8, "1")).IsNull();

        // A link that lost its session can still be open when its successor has the same session.
        first.Lock.Release();
        var successor = links.Add(CreateContext("s"), _entity, await AcceptAsync("1"));
        await Assert.That(links.Find(connection, _entity, "s"u8, "1")).IsSameReferenceAs(successor.Lock);
        successor.End();
        await Assert.That(links.Find(connection, _entity, "s"u8, "1")).IsSameReferenceAs(first.Lock);

        second.End();
        await Assert.That(links.Find(connection, _entity, "s"u8, "3")).IsSameReferenceAs(first.Lock);
        first.End();
        await Assert.That(links.Find(connection, _entity, "s"u8, "1")).IsNull();
        elsewhere.End();
        await Assert.That(links.Count).IsEqualTo(0);
    }

    private Task<LinkAttachResult> AttachAsync(
        FakeAmqpLink link, string? sessionId, SenderSettleMode mode = SenderSettleMode.Mixed, CancellationToken ct = default) =>
        AttachAsync(link, EntityLinkFixture.Map((Filter, sessionId is null ? "40" : TestMessage.Text(sessionId))), mode, ct);

    private Task<LinkAttachResult> AttachAsync(
        FakeAmqpLink link, byte[] filter, SenderSettleMode mode = SenderSettleMode.Mixed, CancellationToken ct = default) =>
        _fixture.Resolver.AttachAsync(CreateContext("link", link, filter, mode), ct).AsTask();

    private AttachContext CreateContext(
        string name, FakeAmqpLink? link = null, byte[]? filter = null, SenderSettleMode mode = SenderSettleMode.Mixed) => new()
        {
            Connection = _fixture.Client.Connection,
            SessionKey = new object(),
            HostName = "bus.example",
            Link = link ?? new FakeAmqpLink(),
            Name = name,
            Direction = LinkDirection.Outgoing,
            Address = "sessions",
            SenderSettleMode = mode,
            EncodedFilter = filter,
        };

    private async Task<ISessionLock> AcceptAsync(string sessionId) =>
        (await _sessions.AcceptAsync(sessionId, TimeSpan.Zero, CancellationToken.None)).Value!;

    private async Task<bool> CanAcceptAsync(string sessionId) =>
        (await _sessions.AcceptAsync(sessionId, TimeSpan.Zero, CancellationToken.None)).IsSuccess;
}

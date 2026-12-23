using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

// Unconfirmed: whether the service dead-letters such a message or refuses it. See docs/compatibility.md.
public class LargeHeaderTests
{
    private const int Limit = 65_536;

    [Test]
    public async Task The_sections_before_the_body_can_have_65536_bytes_together()
    {
        var fixture = new EntityFixture();

        fixture.Send(Create(Limit, bodySize: 100_000));

        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L]);
        await Assert.That(fixture.DeadLetterQueue.SizeInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task A_message_with_one_byte_more_is_accepted_and_dead_lettered()
    {
        var fixture = new EntityFixture();
        var sink = new RecordingDeliverySink();
        fixture.AddConsumer(sink, credit: 10);

        await Assert.That(fixture.Send(Create(Limit + 1))).IsEqualTo(1);
        await Assert.That(fixture.Send()).IsEqualTo(2);

        await Assert.That(sink.Numbers()).IsEquivalentTo([2L]);
        await Assert.That(fixture.Peek()).IsEmpty();
        var dead = fixture.Lock(entity: fixture.DeadLetterQueue).Single();
        await Assert.That(dead.EnqueuedSequenceNumber).IsEqualTo(1);
        await Assert.That(fixture.GetProperty(dead.Message, "DeadLetterReason")).IsEqualTo(PropertyValue.FromString("HeaderSizeExceeded"));
        await Assert.That(fixture.GetProperty(dead.Message, "DeadLetterErrorDescription"))
            .IsEqualTo(PropertyValue.FromString("The size quota for this stream exceeded the limit."));
    }

    [Test]
    public async Task Only_the_messages_of_a_batch_with_a_large_header_are_dead_lettered()
    {
        var fixture = new EntityFixture();
        var normal = new EnqueueItem(TestMessages.CreateText(), default);
        var large = new EnqueueItem(Create(Limit + 1), default);
        var numbers = new long[4];

        var error = fixture.Entity.EnqueueBatch([large, normal, large, normal], numbers);

        await Assert.That(error.IsSuccess).IsTrue();
        await Assert.That(numbers).IsEquivalentTo([1L, 2L, 3L, 4L], CollectionOrdering.Matching);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([2L, 4L], CollectionOrdering.Matching);
        await Assert.That(fixture.Lock(max: 4, fixture.DeadLetterQueue).Select(delivery => delivery.EnqueuedSequenceNumber))
            .IsEquivalentTo([1L, 3L], CollectionOrdering.Matching);
    }

    [Test]
    public async Task A_session_does_not_get_a_message_with_a_large_header()
    {
        var fixture = new SessionFixture();
        fixture.Send(message: Create(Limit + 1));

        await Assert.That(fixture.TryAccept(null).IsSuccess).IsFalse();
        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(fixture.DeadLetterQueue.PeekOne().EnqueuedSequenceNumber).IsEqualTo(1);
    }

    [Test]
    public async Task Subscriptions_share_one_dead_lettered_copy_of_a_message_with_a_large_header()
    {
        var fixture = new TopicFixture();
        MessageEntity[] subscriptions =
        [
            fixture.Subscribe("a"),
            fixture.Subscribe(new SubscriptionDescription("topic", "sessions") { RequiresSession = true }),
        ];
        var message = Create(Limit + 1);

        await Assert.That(fixture.Send(message)).IsEqualTo(1);

        foreach (var subscription in subscriptions)
        {
            await Assert.That(TopicFixture.Peek(subscription)).IsEmpty();
            var dead = TopicFixture.Peek(subscription.DeadLetterQueue!).Single();
            await Assert.That(fixture.Get(dead, "DeadLetterReason")).IsEqualTo("HeaderSizeExceeded");
        }

        await Assert.That(fixture.Topic.Size.Bytes).IsEqualTo(message.Bytes.Length);
    }

    [Test]
    public async Task A_copy_that_an_action_makes_too_large_is_dead_lettered_alone()
    {
        var fixture = new TopicFixture(new CallbackRewriter { Result = Create(Limit + 1) });
        var subscription = fixture.Subscribe("sub", ("a", FakeRuleEvaluator.MatchAll()), ("b", TopicFixture.Set("color", "blue")));

        fixture.Send();

        await Assert.That(TopicFixture.Peek(subscription).Length).IsEqualTo(1);
        await Assert.That(TopicFixture.Peek(subscription.DeadLetterQueue!).Length).IsEqualTo(1);
    }

    internal static EncodedMessage Create(int headerSize, int bodySize = 1)
    {
        var part = new byte[headerSize / 5];
        return TestMessages.Create(
            part, part, part, new byte[headerSize - (4 * part.Length)], new byte[bodySize], deliveryAnnotations: part);
    }
}

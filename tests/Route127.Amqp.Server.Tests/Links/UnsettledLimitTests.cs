using Microsoft.Extensions.Logging.Abstractions;
using Route127.Amqp.Server.Links;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>The limit for deliveries that a client receives and never settles.</summary>
public class UnsettledLimitTests
{
    private const int Limit = SessionWindow.MaxUnsettledDeliveries;

    private static readonly byte[] AcceptedState = AmqpAccepted.Encoded.ToArray();

    [Test]
    public async Task Waits_at_the_limit_until_a_delivery_is_settled()
    {
        var (server, feed) = await FillAsync();

        // The client settles.
        await server.SendAsync(Frames.Disposition(0, null, AcceptedState, settled: true));
        await Assert.That(await ReadTagAsync(server)).IsEqualTo("x");

        // The endpoint settles later, on another thread than the read loop.
        await server.SendAsync(Frames.Disposition(1, null, AcceptedState));
        await ExpectNothingElseAsync(server);
        feed.Link.Settle(1, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        await Assert.That(await ReadTagAsync(server)).IsEqualTo("y");
        await ExpectNothingElseAsync(server);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task A_link_that_ends_makes_room_for_the_others(bool isEndedByServer)
    {
        var (server, feed) = await FillAsync();
        var other = await server.OpenReceiverAsync(1);
        await ExpectNothingElseAsync(server, handle: 1);
        other.Add("other");
        await ExpectNothingElseAsync(server, handle: 1);

        if (isEndedByServer)
        {
            feed.Link.Detach(error: null);
        }
        else
        {
            await server.SendAsync(Frames.Detach(0));
        }

        await Assert.That(await ReadTagAsync(server)).IsEqualTo("other");
    }

    [Test]
    public async Task Settled_deliveries_do_not_count()
    {
        var (server, feed) = await FillAsync();

        await Assert.That(feed.Link.TrySend(new LinkTransfer { DeliveryTag = "s"u8, Settled = true })).IsTrue();

        await Assert.That(await ReadTagAsync(server)).IsEqualTo("s");
    }

    [Test]
    public async Task Queued_deliveries_count_and_make_room_when_they_are_dropped_or_not_tracked()
    {
        var wakes = 0;
        var outbox = new ConnectionOutbox(TimeProvider.System, new FakeMemoryBudget(), () => Interlocked.Increment(ref wakes), NullLogger.Instance, "c1");
        var session = new SessionWindow(channel: 0, nextIncomingId: 0, remoteIncomingWindow: 100, new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget())));
        var first = new Queue(session, 0);
        var second = new Queue(session, 1);
        var third = new Queue(session, 2);
        session.QueuedUnsettled = Limit - 2;
        await Assert.That(TrySend(first)).IsTrue();
        await Assert.That(TrySend(second)).IsTrue();
        await Assert.That(TrySend(third)).IsFalse();

        outbox.Discard(first);
        outbox.NotifyWritable();
        await Assert.That(third.Writable).IsEqualTo(1);
        await Assert.That(TrySend(third)).IsTrue();
        await Assert.That(TrySend(third)).IsFalse();

        // These queues track nothing, like a link that has ended. The writer therefore makes room when it starts a delivery.
        var pipe = new System.IO.Pipelines.Pipe();
        var writer = outbox.RunWriterAsync(pipe.Writer);
        await Eventually.IsTrueAsync(() => Volatile.Read(ref wakes) > 0);
        outbox.NotifyWritable();
        await Assert.That(third.Writable).IsEqualTo(2);
        outbox.Complete();
        await writer.WaitAsync(TestWait.Limit);

        bool TrySend(TransferQueue queue) => outbox.TryEnqueue(queue, new LinkTransfer { DeliveryTag = "t"u8 });
    }

    // Opens link 0, sends as many deliveries as the limit allows and leaves "x" and "y" waiting.
    private static async Task<(LinkServer Server, Feed Feed)> FillAsync()
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(0);
        feed.SettlesAtOnce = false;
        await server.SendAsync(Credit(0));
        feed.Add([.. Enumerable.Repeat("m", Limit), "x", "y"]);
        for (var i = 0; i < Limit; i++)
        {
            await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        }

        await ExpectNothingElseAsync(server);
        return (server, feed);
    }

    // The credit and the session window stay far above the limit, so that only the limit can stop a delivery.
    private static byte[] Credit(uint handle, bool echo = false) =>
        Frames.Credit(handle, 1_000_000, echo: echo, incomingWindow: 1_000_000);

    // Unlike the method of the server, this keeps the session window open.
    private static async Task ExpectNothingElseAsync(LinkServer server, uint handle = 0)
    {
        await server.SendAsync(Credit(handle, echo: true));
        await server.Received.ReadAsync(AmqpDescriptor.Flow);
    }

    private static async Task<string?> ReadTagAsync(LinkServer server)
    {
        while (true)
        {
            var frame = await server.Received.ReadAsync();
            if (frame.Code == AmqpDescriptor.Transfer)
            {
                return frame.Transfer().Tag;
            }
        }
    }

    private sealed class Queue(SessionWindow session, uint handle) : TransferQueue(session, handle)
    {
        public int Writable { get; private set; }

        protected internal override void OnWritable() => Writable++;
    }
}

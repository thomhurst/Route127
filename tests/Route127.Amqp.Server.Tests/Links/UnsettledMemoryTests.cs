using System.Buffers.Binary;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Amqp.Server.Links;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>What unsettled deliveries cost, and the limit for all sessions of a connection together.</summary>
public class UnsettledMemoryTests
{
    private const int Count = 200;

    // Whole blocks only.
    private const long Charge = Count / UnsettledTotal.BlockSize * UnsettledTotal.BlockSize * UnsettledTotal.DeliveryCost;

    private static readonly byte[] AcceptedState = AmqpAccepted.Encoded.ToArray();

    [Test]
    [Arguments("settled by client")]
    [Arguments("settled by endpoint")]
    [Arguments("detach")]
    [Arguments("detach by server")]
    [Arguments("end")]
    [Arguments("close")]
    [Arguments("disconnect")]
    [Arguments("shutdown")]
    public async Task Deliveries_to_the_client_count_until_they_are_settled_or_their_link_ends(string end)
    {
        var server = await new LinkServer().BeginAsync();
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, Count));
        feed.Add([.. Enumerable.Repeat("m", Count)]);
        for (var i = 0; i < Count; i++)
        {
            await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        }

        await Assert.That(server.Memory.Used).IsEqualTo(Charge);

        switch (end)
        {
            case "settled by client":
                await server.SendAsync(Frames.Disposition(0, Count - 1, AcceptedState, settled: true));
                break;
            case "settled by endpoint":
                await server.SendAsync(Frames.Disposition(0, Count - 1, AcceptedState));
                break;
            default:
                await EndAsync(server, feed.Link, end);
                break;
        }

        await Eventually.IsTrueAsync(() => server.Memory.Used == 0);
    }

    [Test]
    [Arguments("settled")]
    [Arguments("detach")]
    [Arguments("detach by server")]
    [Arguments("end")]
    [Arguments("close")]
    [Arguments("disconnect")]
    [Arguments("shutdown")]
    public async Task Messages_of_the_client_count_until_they_are_settled_or_their_link_ends(string end)
    {
        var server = await new LinkServer { AcceptsAtOnce = false, Credit = 2 * Count }.BeginAsync();
        var inbox = await server.OpenSenderAsync(0);
        await server.SendAsync([.. Enumerable.Range(0, Count).Select(id => Frames.Transfer(0, (uint)id, "t", [1]))]);
        await server.ExpectNothingElseAsync();
        await Assert.That(server.Memory.Used).IsEqualTo(Charge);

        if (end == "settled")
        {
            for (var id = 0u; id < Count; id++)
            {
                inbox.Link.Settle(id, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
            }
        }
        else
        {
            await EndAsync(server, inbox.Link, end);
        }

        await Eventually.IsTrueAsync(() => server.Memory.Used == 0);
    }

    [Test]
    [Arguments("discard")]
    [Arguments("stop session")]
    [Arguments("complete")]
    public async Task Queued_deliveries_count_until_they_are_dropped(string end)
    {
        var memory = new FakeMemoryBudget();
        var outbox = new ConnectionOutbox(TimeProvider.System, memory, () => { }, NullLogger.Instance, "c1");
        var session = new SessionWindow(channel: 0, nextIncomingId: 0, remoteIncomingWindow: 1000, new UnsettledTotal(new SharedConnectionMemory(memory)));
        var queue = new Queue(session);
        for (var i = 0; i < Count; i++)
        {
            await Assert.That(outbox.TryEnqueue(queue, new LinkTransfer { DeliveryTag = "t"u8 })).IsTrue();
        }

        await Assert.That(memory.Used).IsEqualTo(Charge);

        if (end == "discard")
        {
            outbox.Discard(queue);
        }
        else
        {
            if (end == "complete")
            {
                // The transport failed. The read loop ends the sessions later.
                outbox.Complete();
            }

            outbox.StopSession(session);
        }

        await Assert.That(memory.Used).IsEqualTo(0);
    }

    [Test]
    public async Task Sessions_share_the_limit_of_their_connection_for_deliveries_to_the_client()
    {
        var memory = new FakeMemoryBudget();
        var server = await new LinkServer { Memory = memory }.BeginAsync();
        var first = await server.OpenReceiverAsync(0);
        var second = await OpenSecondSessionAsync(server, isReceiver: true);
        await server.SendAsync(Frames.Credit(0, 10), OnSecondChannel(Frames.Credit(0, 10)));
        await server.ExpectNothingElseAsync();
        Fill(server, server.Sessions.First().Memory.UnsettledOutgoing);

        first.Add("first");
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        server.Feeds.Last().Add("second");
        await server.ExpectNothingElseAsync();

        // Another connection of the same server has a limit of its own.
        var other = await new LinkServer { Memory = memory }.BeginAsync();
        var otherFeed = await other.OpenReceiverAsync(0);
        await other.SendAsync(Frames.Credit(0, 10));
        otherFeed.Add("other");
        await other.Received.ReadAsync(AmqpDescriptor.Transfer);

        // What ends in one session makes room in another one.
        await server.SendAsync(Frames.End());
        await ExpectAsync(server, AmqpDescriptor.End, channel: 0);
        await ExpectAsync(server, AmqpDescriptor.Transfer, channel: 1);
        await Assert.That(second).IsEqualTo((ushort)1);
    }

    [Test]
    public async Task Sessions_share_the_limit_of_their_connection_for_messages_of_the_client()
    {
        var server = await new LinkServer { AcceptsAtOnce = false, Credit = 0 }.BeginAsync();
        var inbox = await server.OpenSenderAsync(0);
        await OpenSecondSessionAsync(server, isReceiver: false);
        Fill(server, server.Sessions.First().Memory.UnsettledIncoming);

        await server.SendAsync(Frames.Transfer(0, 0, "t", [1]));
        await server.ExpectNothingElseAsync();
        await Assert.That(inbox.Messages.Count).IsEqualTo(1);

        await server.SendAsync(OnSecondChannel(Frames.Transfer(0, 0, "t", [1])));
        var detach = await ExpectAsync(server, AmqpDescriptor.Detach, channel: 1);
        await Assert.That(detach.Condition).IsEqualTo("amqp:resource-limit-exceeded");
        await Assert.That(server.Inboxes.Last().Messages.Count).IsEqualTo(0);

        // The first link still works.
        inbox.Link.Settle(0, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await server.SendAsync(Frames.Transfer(0, 1, "t", [1]));
        await server.ExpectNothingElseAsync();
        await Assert.That(inbox.Messages.Count).IsEqualTo(2);
    }

    [Test]
    public async Task Delivery_that_waits_because_of_other_connections_is_sent_when_they_make_room()
    {
        var (server, feed, shared) = await OpenBesideFullConnectionsAsync();

        // Up to the small amount, the others do not matter.
        feed.Add("first", "second");
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await server.ExpectNothingElseAsync();
        await Assert.That(shared.WaitingCount).IsEqualTo(1);

        // The client sends nothing here, so only the others can wake its connection.
        shared.Release(shared.MaxBytes);
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await Assert.That(shared.WaitingCount).IsEqualTo(0);
    }

    [Test]
    public async Task Connection_that_ends_while_it_waits_for_others_is_forgotten()
    {
        var (server, feed, shared) = await OpenBesideFullConnectionsAsync();
        feed.Add("first", "second");
        await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        await Eventually.IsTrueAsync(() => shared.WaitingCount == 1);

        server.Connection.Disconnect();

        await Eventually.IsTrueAsync(() => shared.WaitingCount == 0);
    }

    [Test]
    public async Task Client_that_settles_gets_all_deliveries_while_others_use_the_limit_for_all()
    {
        const int Deliveries = 100;
        var (server, feed, shared) = await OpenBesideFullConnectionsAsync();
        feed.Add([.. Enumerable.Repeat("m", Deliveries)]);
        for (var id = 0u; id < Deliveries; id++)
        {
            await server.Received.ReadAsync(AmqpDescriptor.Transfer);
            await server.SendAsync(Frames.Disposition(id, id, AcceptedState, settled: true));
        }

        await Assert.That(shared.IsFull).IsTrue();
    }

    [Test]
    public async Task Client_that_sends_keeps_its_link_while_others_use_the_limit_for_all()
    {
        var memory = new FakeMemoryBudget { Limit = 64 * 1024 * 1024 };
        var server = await new LinkServer { AcceptsAtOnce = false, Memory = memory }.BeginAsync();
        var inbox = await server.OpenSenderAsync(0);
        var total = server.Sessions.Single().Memory.UnsettledIncoming;
        lock (server.Sessions.Single().Outbox.Lock)
        {
            total.Change(UnsettledTotal.LowestMax);
        }

        var shared = server.Connection.Host.SharedMemory;
        shared.Add(shared.MaxBytes);

        await server.SendAsync(Frames.Transfer(0, 0, "t", [1]));

        await server.ExpectNothingElseAsync();
        await Assert.That(inbox.Messages.Count).IsEqualTo(1);
    }

    // All connections share the lock of the list, so refused deliveries must not take it again and again.
    [Test]
    public async Task Connection_that_waits_for_others_is_added_once_until_it_is_woken()
    {
        var (shared, outbox, session) = CreateFullOutbox(() => { });
        var queues = Enumerable.Range(0, 3).Select(_ => new Queue(session)).ToArray();
        await Assert.That(TryEnqueue(outbox, queues[0])).IsFalse();
        await Assert.That(shared.WaitingCount).IsEqualTo(1);

        // Only a second call could add it again.
        shared.RemoveWaiting(outbox);
        await Assert.That(TryEnqueue(outbox, queues[1])).IsFalse();
        outbox.NotifyWritable();
        await Assert.That(shared.WaitingCount).IsEqualTo(0);

        outbox.OnOthersMadeRoom();
        await Assert.That(TryEnqueue(outbox, queues[2])).IsFalse();
        await Assert.That(shared.WaitingCount).IsEqualTo(1);
    }

    [Test]
    public async Task Connection_is_woken_when_others_make_room_while_it_starts_to_wait()
    {
        for (var i = 0; i < 2_000; i++)
        {
            var woken = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var (shared, outbox, session) = CreateFullOutbox(() => woken.TrySetResult());
            using var start = new Barrier(2);
            var release = Task.Factory.StartNew(
                () =>
                {
                    start.SignalAndWait();
                    shared.Release(shared.MaxBytes);
                },
                CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
            start.SignalAndWait();
            var isAccepted = TryEnqueue(outbox, new Queue(session));
            await release;

            if (!isAccepted)
            {
                // The limit only ends a test that would hang.
                await woken.Task.WaitAsync(TestWait.Limit);
            }
        }
    }

    // 153 MB is 40% of what .NET gives the server in a container of 512 MB. One full session must fit there.
    [Test]
    [Arguments(1L, 1_024)]
    [Arguments(8L, 5_242)]
    [Arguments(77L, 50_462)]
    [Arguments(153L, 100_270)]
    [Arguments(1_000L, 262_144)]
    public async Task The_limit_of_a_connection_depends_on_the_budget(long megabytes, int expected)
    {
        var memory = new FakeMemoryBudget { Limit = megabytes * 1024 * 1024 };

        await Assert.That(new UnsettledTotal(new SharedConnectionMemory(memory)).Max).IsEqualTo(expected);
        await Assert.That(new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget())).Max).IsEqualTo(UnsettledTotal.HighestMax);
    }

    // Without this, a client could fill one session after the other, and nothing would count what they keep.
    [Test]
    [Arguments("one by one")]
    [Arguments("link")]
    [Arguments("clear")]
    public async Task A_large_table_shrinks_when_its_deliveries_are_settled(string end)
    {
        const int Large = 50_000;
        var server = await new LinkServer().BeginAsync();
        await server.OpenReceiverAsync(0);
        var link = (Link)server.Feeds.Single().Link;
        var total = new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget()));
        var tracker = new DeliveryTracker(total);
        for (var id = 0u; id < Large; id++)
        {
            tracker.Add(id, link, "t"u8);
        }

        await Assert.That((tracker.Count, total.Count)).IsEqualTo((Large, Large));
        switch (end)
        {
            case "one by one":
                for (var id = 0u; id < Large - 1; id++)
                {
                    tracker.Remove(id, link);
                }

                // One that nobody settles does not keep the table large.
                await Assert.That(tracker.Capacity).IsLessThanOrEqualTo(DeliveryTracker.KeptCapacity);
                await Assert.That(tracker.TryTakeOutcome(Large - 1, settled: true, out _)).IsTrue();
                break;
            case "link":
                tracker.RemoveAll(link);
                break;
            case "clear":
                tracker.Clear();
                break;
        }

        await Assert.That((tracker.Count, total.Count)).IsEqualTo((0, 0));
        await Assert.That(tracker.Capacity).IsLessThanOrEqualTo(DeliveryTracker.KeptCapacity);
    }

    [Test]
    public async Task Counted_bytes_are_close_to_the_memory_of_the_deliveries()
    {
        var server = await new LinkServer().BeginAsync();
        await server.OpenReceiverAsync(0);
        var link = (Link)server.Feeds.Single().Link;

        // Different sizes, because the free part of the table depends on it.
        long allocated = 0;
        long counted = 0;
        foreach (var count in new[] { 5_000, 10_000, 20_000, 30_000, 40_000, 65_536 })
        {
            var memory = new FakeMemoryBudget();
            var tracker = new DeliveryTracker(new UnsettledTotal(new SharedConnectionMemory(memory)));
            for (var id = 0u; id < count; id++)
            {
                tracker.Add(id, link, "0123456789abcdef"u8);
            }

            // What the table has now, without the smaller ones that it has replaced.
            var before = GC.GetAllocatedBytesForCurrentThread();
            _ = new Dictionary<uint, TrackedDelivery>(tracker.Capacity);
            allocated += GC.GetAllocatedBytesForCurrentThread() - before;
            counted += memory.Used;
            tracker.Clear();
        }

        await Assert.That((double)counted / allocated).IsBetween(0.75, 1.25);
    }

    /// <summary>
    /// Opens a link to a client when other connections use the limit for all. The client has room for one more delivery of the
    /// small amount that it can still have.
    /// </summary>
    private static async Task<(LinkServer Server, Feed Feed, SharedConnectionMemory Shared)> OpenBesideFullConnectionsAsync()
    {
        var server = await new LinkServer { Memory = new FakeMemoryBudget { Limit = 64 * 1024 * 1024 } }.BeginAsync();
        var feed = await server.OpenReceiverAsync(0);
        await server.SendAsync(Frames.Credit(0, 1000));
        await server.ExpectNothingElseAsync();
        var total = server.Sessions.Single().Memory.UnsettledOutgoing;
        lock (server.Sessions.Single().Outbox.Lock)
        {
            total.Change(UnsettledTotal.LowestMax - 1);
        }

        var shared = server.Connection.Host.SharedMemory;
        shared.Add(shared.MaxBytes);
        return (server, feed, shared);
    }

    /// <summary>Creates an outbox that has the small amount already, when other connections use the limit for all.</summary>
    private static (SharedConnectionMemory Shared, ConnectionOutbox Outbox, SessionWindow Session) CreateFullOutbox(Action wakeReadLoop)
    {
        var memory = new FakeMemoryBudget { Limit = 64 * 1024 * 1024 };
        var shared = new SharedConnectionMemory(memory);
        var total = new UnsettledTotal(shared);
        total.Change(UnsettledTotal.LowestMax);
        shared.Add(shared.MaxBytes);
        var outbox = new ConnectionOutbox(TimeProvider.System, memory, wakeReadLoop, NullLogger.Instance, "c1");
        return (shared, outbox, new SessionWindow(channel: 0, nextIncomingId: 0, remoteIncomingWindow: 1000, total));
    }

    private static bool TryEnqueue(ConnectionOutbox outbox, Queue queue) => outbox.TryEnqueue(queue, new LinkTransfer { DeliveryTag = "t"u8 });

    // Leaves room for one delivery.
    private static void Fill(LinkServer server, UnsettledTotal total)
    {
        lock (server.Sessions.First().Outbox.Lock)
        {
            total.Change(total.Max - 1 - total.Count);
        }
    }

    private static async Task<ushort> OpenSecondSessionAsync(LinkServer server, bool isReceiver)
    {
        await server.SendAsync(Frames.Begin(channel: 1), Frames.Attach(0, isReceiver, channel: 1));
        await ExpectAsync(server, AmqpDescriptor.Begin, channel: 1);
        return (await ExpectAsync(server, AmqpDescriptor.Attach, channel: 1)).Channel;
    }

    private static byte[] OnSecondChannel(byte[] frame)
    {
        BinaryPrimitives.WriteUInt16BigEndian(frame.AsSpan(6), 1);
        return frame;
    }

    private static async Task<ReceivedFrame> ExpectAsync(LinkServer server, ulong code, ushort channel)
    {
        var frame = await server.Received.ReadAsync(code);
        await Assert.That(frame.Channel).IsEqualTo(channel);
        return frame;
    }

    private static async Task EndAsync(LinkServer server, IAmqpLink link, string end)
    {
        switch (end)
        {
            case "detach":
                await server.SendAsync(Frames.Detach(0));
                break;
            case "detach by server":
                link.Detach(error: null);
                break;
            case "end":
                await server.SendAsync(Frames.End());
                break;
            case "close":
                await server.SendAsync(Frames.Close());
                break;
            case "disconnect":
                server.Connection.Disconnect();
                break;
            case "shutdown":
                await server.Connection.ShutDownAsync();
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(end), end, null);
        }
    }

    private sealed class Queue(SessionWindow session) : TransferQueue(session, handle: 0)
    {
        protected internal override void OnWritable()
        {
        }
    }
}

using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Amqp.Server.Links;
using Route127.Testing;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>What the sessions of a connection keep after a peak. docs/architecture.md has the numbers.</summary>
public class IdleSessionMemoryTests
{
    private const int Sessions = AmqpConnection.ChannelMax + 1;

    [Test]
    [Arguments(0)]
    [Arguments(1)]
    public async Task Tables_of_all_sessions_together_keep_little_memory(int left)
    {
        // In both directions, for the most sessions of a connection.
        const long MaxBytes = 7_500_000;

        // Close to the largest table that one session alone may keep.
        const uint Deliveries = 900;

        // One for each tracker, because a link belongs to one session.
        var links = CreateLinks(Sessions);
        long bytes = 0;
        var most = 0;
        for (var direction = 0; direction < 2; direction++)
        {
            var total = new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget()));
            var trackers = Enumerable.Range(0, Sessions).Select(_ => new DeliveryTracker(total)).ToArray();
            foreach (var (tracker, link) in trackers.Zip(links))
            {
                Fill(tracker, link, Deliveries);
                most = Math.Max(most, tracker.Capacity);
                for (var id = (uint)left; id < Deliveries; id++)
                {
                    tracker.Remove(id, link);
                }
            }

            await Assert.That(total.Count).IsEqualTo(left * Sessions);
            await Assert.That(total.SparseCapacity).IsLessThanOrEqualTo(UnsettledTotal.MaxSparseCapacity);

            // An entry also has its hash code, the index of the next entry and its key, and there is a bucket for it.
            bytes += trackers.Sum(tracker => (long)tracker.Capacity) * (Unsafe.SizeOf<TrackedDelivery>() + (4 * sizeof(int)) + sizeof(int));

            // Nothing stays counted when the links end.
            foreach (var (tracker, link) in trackers.Zip(links))
            {
                tracker.RemoveAll(link);
            }

            await Assert.That(total.SparseCapacity).IsEqualTo(0);
            await Assert.That(trackers.Sum(tracker => tracker.Capacity)).IsEqualTo(0);
        }

        await Assert.That(most).IsGreaterThanOrEqualTo((int)Deliveries);
        await Assert.That(bytes).IsLessThanOrEqualTo(MaxBytes);
    }

    [Test]
    public async Task Tables_with_a_usual_load_do_not_allocate_again()
    {
        const int Active = 20;
        const uint Prefetch = 100;
        var link = CreateLink();
        var total = new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget()));
        var trackers = Enumerable.Range(0, Active).Select(_ => new DeliveryTracker(total)).ToArray();
        Cycle();

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 10; i++)
        {
            Cycle();
        }

        await Assert.That(GC.GetAllocatedBytesForCurrentThread() - before).IsEqualTo(0);

        void Cycle()
        {
            foreach (var tracker in trackers)
            {
                Fill(tracker, link, Prefetch);
                for (var id = 0u; id < Prefetch; id++)
                {
                    tracker.Remove(id, link);
                }
            }
        }
    }

    [Test]
    public async Task A_table_that_fills_again_no_longer_counts_as_unused()
    {
        var link = CreateLink();
        var total = new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget()));
        var tracker = new DeliveryTracker(total);
        Fill(tracker, link, 100);
        for (var id = 1u; id < 100; id++)
        {
            tracker.Remove(id, link);
        }

        await Assert.That(total.SparseCapacity).IsEqualTo(tracker.Capacity);

        Fill(tracker, link, 100);

        await Assert.That(total.SparseCapacity).IsEqualTo(0);
    }

    [Test]
    public async Task A_session_keeps_no_large_tables_for_links_that_have_ended()
    {
        const uint Links = 500;
        LinkRegistry? registry = null;
        var session = CreateSession(created => registry = new LinkRegistry(created, new Resolver()));
        for (var handle = 0u; handle < Links; handle++)
        {
            session.OnAttach(Frames.Attach(handle, isReceiver: true, name: $"link{handle}").AsSpan(8));
        }

        await Assert.That(session.LinkCapacity).IsGreaterThanOrEqualTo((int)Links);
        await Assert.That(registry!.LinkCapacity).IsGreaterThanOrEqualTo((int)Links);

        // One link that stays does not keep the tables large.
        for (var handle = 1u; handle < Links; handle++)
        {
            session.OnDetach(Frames.Detach(handle).AsSpan(8));
        }

        await Assert.That(session.LinkCapacity).IsLessThanOrEqualTo(LinkTable.KeptCapacity);
        await Assert.That(registry.LinkCapacity).IsLessThanOrEqualTo(LinkTable.KeptCapacity);
    }

    [Test]
    public async Task A_session_keeps_no_large_list_of_links_that_waited_for_its_window()
    {
        var window = new SessionWindow(0, 0, 0, new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget())));
        var queues = Enumerable.Range(0, 500).Select(_ => new Queue(window)).ToArray();
        window.Parked.AddRange(queues);
        window.Unpark(queues[0]);
        await Assert.That(window.Parked.Count).IsEqualTo(499);

        // The window opens. The links end later.
        window.Parked.Clear();
        window.Unpark(queues[1]);

        await Assert.That(window.Parked.Capacity).IsLessThanOrEqualTo(SessionWindow.KeptParked);
    }

    private static void Fill(DeliveryTracker tracker, Link link, uint count)
    {
        for (var id = 0u; id < count; id++)
        {
            tracker.Add(id, link, "t"u8);
        }
    }

    private static Link CreateLink() => CreateLinks(1)[0];

    private static List<Link> CreateLinks(int count)
    {
        var resolver = new Resolver();
        var session = CreateSession(created => new LinkRegistry(created, resolver));
        for (var handle = 0u; handle < count; handle++)
        {
            session.OnAttach(Frames.Attach(handle, isReceiver: true, name: $"link{handle}").AsSpan(8));
        }

        return resolver.Links;
    }

    private static AmqpSession CreateSession(Func<AmqpSession, ISessionHandler> createHandler)
    {
        var host = new AmqpConnectionHost(
            new AmqpServerIdentity("Test", "1"), new FakeMemoryBudget(), TimeProvider.System, NullLogger.Instance, createHandler);
        var connection = new AmqpConnection(host, new DuplexPipePair().Server, new ConnectionInfo("c1", null, false, false));
        return new AmqpSession(connection, 0, new AmqpBegin { IncomingWindow = int.MaxValue });
    }

    private sealed class Queue(SessionWindow session) : TransferQueue(session, handle: 0)
    {
        protected internal override void OnWritable()
        {
        }
    }

    private sealed class Resolver : ILinkEndpointResolver, IOutgoingLink
    {
        public List<Link> Links { get; } = [];

        public ValueTask<LinkAttachResult> AttachAsync(AttachContext context, CancellationToken ct)
        {
            Links.Add((Link)context.Link);
            return new(new LinkAttachResult { Outgoing = this });
        }

        public void OnFlow(uint credit, bool drain)
        {
        }

        public void OnDisposition(uint deliveryId, ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome)
        {
        }

        public void OnWritable()
        {
        }

        public void OnDetached()
        {
        }
    }
}

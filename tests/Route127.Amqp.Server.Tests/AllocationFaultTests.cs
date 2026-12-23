using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Amqp.Server.Links;
using Route127.Amqp.Server.Tests.Links;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.Server.Tests;

/// <summary>
/// What the outbox and the links leave behind when an allocation fails. Each test repeats its steps and lets the first allocation
/// fail, then the second and so on, until there is none left to fail. A change of the order of statements is therefore noticed.
/// </summary>
public class AllocationFaultTests
{
    private const string Condition = "amqp:internal-error";

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Delivery_that_cannot_be_queued_changes_nothing(bool settled)
    {
        var failures = 0;
        for (var number = 1; ; number++)
        {
            var test = new Outbox();
            var link = new Queue(test.Session, 0);
            var other = new Queue(test.Session, 1);
            await Assert.That(test.TrySend(other, "a", settled)).IsTrue();
            var used = test.Memory.Used;

            var hasFailed = AllocationFault.Run(number, () => test.TrySend(link, "b", settled));
            if (!hasFailed)
            {
                break;
            }

            failures++;
            await Assert.That(test.Session.QueuedDeliveries).IsEqualTo(1);
            await Assert.That(test.Session.QueuedUnsettled).IsEqualTo(settled ? 0 : 1);
            await Assert.That(test.Memory.Used).IsEqualTo(used);
            await Assert.That(link.ItemCount).IsEqualTo(0);

            // The links still take turns, and each delivery is written once.
            await Assert.That(test.TrySend(link, "c", settled)).IsTrue();
            await Assert.That(test.TrySend(other, "d", settled)).IsTrue();
            await Assert.That(await test.WriteAsync(3)).IsEqualTo("a c d");
            await Assert.That(test.Session.QueuedDeliveries).IsEqualTo(0);
            await Assert.That(test.Session.QueuedUnsettled).IsEqualTo(0);
            test.EndSession();
            await Assert.That(test.Memory.Used).IsEqualTo(0);
        }

        // The array with the tag, the list of turns and the items.
        await Assert.That(failures).IsEqualTo(3);
    }

    [Test]
    public async Task Refusal_that_cannot_be_noted_is_noted_by_the_next_attempt()
    {
        var test = new Outbox(window: 0);
        var link = new Queue(test.Session, 0);

        await Assert.That(AllocationFault.Run(1, () => test.TrySend(link, "a"))).IsTrue();
        await Assert.That(link.IsRefused).IsFalse();

        await Assert.That(test.TrySend(link, "a")).IsFalse();
        test.Connection.UpdateWindow(test.Session, clientNextIncomingId: null, clientIncomingWindow: 10);
        test.Connection.NotifyWritable();
        await Assert.That(link.WritableCalls).IsEqualTo(1);
    }

    [Test]
    public async Task Message_that_cannot_become_large_stays_counted_for_its_connection()
    {
        const int Bytes = 1024 * 1024;
        var failures = 0;
        for (var number = 1; ; number++)
        {
            var budget = new FakeMemoryBudget();
            var shared = new SharedConnectionMemory(budget);
            var connection = new ConnectionMemory(shared);
            await Assert.That(connection.AddPartial(Bytes, ignoresBudget: false)).IsNull();
            if (!AllocationFault.Run(number, () => connection.StartLarge(Bytes)))
            {
                break;
            }

            failures++;
            await Assert.That(shared.LargeMessages.Bytes).IsEqualTo(0);
            await Assert.That(budget.Used).IsEqualTo(Bytes);

            // The link still has the message as a partly received one, and gives it back when its session ends.
            connection.ReleasePartial(Bytes);
            await Assert.That(budget.Used).IsEqualTo(0);

            // The connection has exactly its limit again.
            await Assert.That(connection.AddPartial(connection.MaxPartialBytes + 1, ignoresBudget: false)).IsEqualTo(MemoryLimit.Connection);
            await Assert.That(connection.AddPartial(connection.MaxPartialBytes, ignoresBudget: false)).IsNull();
        }

        // The message, and its place in the set.
        await Assert.That(failures).IsEqualTo(2);
    }

    [Test]
    public async Task Tracked_deliveries_stay_counted_right()
    {
        // Enough to make the table grow and shrink again.
        const int Deliveries = 3 * DeliveryTracker.KeptCapacity;
        var server = await new LinkServer().BeginAsync();
        var endpoint = (Link)(await server.OpenReceiverAsync(0)).Link;
        var failures = 0;
        for (var number = 1; ; number++)
        {
            var memory = new FakeMemoryBudget();
            var total = new UnsettledTotal(new SharedConnectionMemory(memory));
            var tracker = new DeliveryTracker(total);
            var added = new List<uint>();
            var hasFailed = AllocationFault.Run(number, () =>
            {
                for (var id = 0u; id < Deliveries; id++)
                {
                    tracker.Add(id, endpoint, tag: default);
                    added.Add(id);
                }

                foreach (var id in added.ToArray())
                {
                    if (tracker.Remove(id, endpoint))
                    {
                        added.Remove(id);
                    }
                }
            });

            await Assert.That(tracker.Count).IsEqualTo(added.Count);
            await Assert.That(total.Count).IsEqualTo(added.Count);
            await Assert.That(endpoint.TrackedDeliveries).IsEqualTo(added.Count);

            tracker.RemoveAll(endpoint);
            await Assert.That((tracker.Count, total.Count, total.SparseCapacity, endpoint.TrackedDeliveries)).IsEqualTo((0, 0, 0, 0));
            await Assert.That(memory.Used).IsEqualTo(0);
            if (!hasFailed)
            {
                break;
            }

            failures++;
        }

        await Assert.That(failures).IsGreaterThan(10);
    }

    [Test]
    public async Task Table_that_cannot_get_smaller_stays_counted_until_another_session_makes_it_smaller()
    {
        // Close to the largest table that one session alone may keep.
        const uint Deliveries = 900;
        var server = await new LinkServer().BeginAsync();
        var link = (Link)(await server.OpenReceiverAsync(0)).Link;
        var total = new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget()));
        var trackers = Enumerable.Range(0, 40).Select(_ => new DeliveryTracker(total)).ToArray();
        foreach (var tracker in trackers)
        {
            for (var id = 0u; id < Deliveries; id++)
            {
                tracker.Add(id, link, tag: default);
            }
        }

        AllocationFault.RunWithoutMemory(() =>
        {
            foreach (var tracker in trackers)
            {
                for (var id = 2u; id < Deliveries; id++)
                {
                    tracker.Remove(id, link);
                }
            }
        });

        var kept = trackers.Sum(tracker => tracker.Capacity);
        await Assert.That(kept).IsGreaterThan(UnsettledTotal.MaxSparseCapacity);
        await Assert.That(total.SparseCapacity).IsEqualTo(kept);

        // One busy session is enough, and the others stay idle.
        var busy = new DeliveryTracker(total);
        for (var i = 0; i < trackers.Length; i++)
        {
            busy.Add(0, link, tag: default);
            busy.Remove(0, link);
        }

        await Assert.That(trackers.Sum(tracker => tracker.Capacity)).IsLessThanOrEqualTo(UnsettledTotal.MaxSparseCapacity);
        await Assert.That(total.SparseCapacity).IsLessThanOrEqualTo(UnsettledTotal.MaxSparseCapacity);
        await Assert.That(trackers.Select(tracker => tracker.Count)).All(count => count == 2);

        foreach (var tracker in trackers)
        {
            tracker.Clear();
        }

        await Assert.That((total.Count, total.SparseCapacity)).IsEqualTo((0, 0));
    }

    // The links of a session can end before it does, or with it. There is no memory at any time, so no retry can empty the chain.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Ended_sessions_whose_tables_could_not_get_smaller_are_forgotten(bool isLinkFirst)
    {
        const uint Deliveries = 900;
        var server = await new LinkServer().BeginAsync();
        var link = (Link)(await server.OpenReceiverAsync(0)).Link;
        var total = new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget()));
        var trackers = Enumerable.Range(0, 40).Select(_ => new DeliveryTracker(total)).ToArray();
        foreach (var tracker in trackers)
        {
            for (var id = 0u; id < Deliveries; id++)
            {
                tracker.Add(id, link, tag: default);
            }
        }

        var waiting = 0;
        AllocationFault.RunWithoutMemory(() =>
        {
            foreach (var tracker in trackers)
            {
                for (var id = 2u; id < Deliveries; id++)
                {
                    tracker.Remove(id, link);
                }
            }

            waiting = CountUntrimmed(total);

            // From the middle, then the two ends, so that each kind of neighbour is there.
            foreach (var tracker in trackers.Skip(1).SkipLast(1).Concat([trackers[0], trackers[^1]]))
            {
                if (isLinkFirst)
                {
                    link.TrackedDeliveries = tracker.Count;
                    tracker.RemoveAll(link);
                }
                else
                {
                    tracker.Clear();
                }
            }
        });

        await Assert.That(waiting).IsGreaterThan(3);
        await Assert.That(CountUntrimmed(total)).IsEqualTo(0);
        await Assert.That((total.Count, total.SparseCapacity)).IsEqualTo((0, 0));

        static int CountUntrimmed(UnsettledTotal total)
        {
            var count = 0;
            for (var tracker = total.FirstUntrimmed; tracker is not null; tracker = tracker.NextUntrimmed)
            {
                count++;
            }

            return count;
        }
    }

    // Nothing else happens on a connection that only waits for a resolver, so the timer has to make up for the wake.
    [Test]
    public async Task Connection_finishes_when_the_wake_for_the_last_answer_was_lost()
    {
        var hasMemory = true;
        var lost = 0;
        var answer = new TaskCompletionSource<LinkAttachResult>();
        var late = new RecordingOutgoingLink();
        var server = await new LinkServer
        {
            Answer = (_, _) => new(answer.Task),
            WakeQueue = item =>
            {
                if (Volatile.Read(ref hasMemory))
                {
                    return ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal: false);
                }

                Interlocked.Increment(ref lost);
                return false;
            },
        }.BeginAsync();
        await server.SendAsync(Frames.Attach(0, isReceiver: true));
        await server.ExpectAttachesAsync(1);
        await server.SendAsync(Frames.Close());
        await server.Received.ReadAsync(AmqpDescriptor.Close);
        Volatile.Write(ref hasMemory, false);

        // A wake can get lost only while the read loop waits. So after the first one that does, the answer gets lost too.
        await Eventually.IsTrueAsync(() =>
        {
            server.Sessions.Single().OnOutOfMemory(new OutOfMemoryException());
            return Volatile.Read(ref lost) > 0;
        });
        var before = Volatile.Read(ref lost);
        answer.SetResult(new LinkAttachResult { Outgoing = late });
        await Assert.That(Volatile.Read(ref lost)).IsEqualTo(before + 1);
        await Assert.That(server.Connection.Completion.IsCompleted).IsFalse();

        Volatile.Write(ref hasMemory, true);
        await Eventually.AdvanceUntilAsync(server.Connection.Clock, () => server.Connection.Completion.IsCompleted);

        await server.Connection.WaitForCompletionAsync();
        await Assert.That(late.DetachedCalls).IsEqualTo(1);
    }

    // The connection waits for its writer when it ends. After the close limit, only the timer can still wake that.
    [Test]
    public async Task Connection_finishes_when_the_wakes_of_its_writer_were_lost()
    {
        var hasMemory = true;
        var lost = 0;
        var connection = await TestConnection.OpenAsync(open: Frames.Open(idleTimeOut: 30_000), writerQueue: item =>
        {
            if (Volatile.Read(ref hasMemory))
            {
                return ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal: false);
            }

            Interlocked.Increment(ref lost);
            return false;
        });
        Volatile.Write(ref hasMemory, false);

        // A wake can get lost only while the writer waits. So after the first heartbeat that does, the writer waits until there is
        // memory again.
        await Eventually.AdvanceUntilAsync(connection.Clock, () => Volatile.Read(ref lost) > 0);
        var before = Volatile.Read(ref lost);
        connection.Disconnect();

        // The end of the read loop aborts the writer, and then completes it. The close limit has started before the second.
        await Eventually.IsTrueAsync(() => Volatile.Read(ref lost) >= before + 2);
        connection.Clock.Advance(AmqpConnection.CloseLimit);
        await Assert.That(Volatile.Read(ref lost)).IsGreaterThan(before + 2);
        await Assert.That(connection.Completion.IsCompleted).IsFalse();

        Volatile.Write(ref hasMemory, true);
        await Eventually.AdvanceUntilAsync(connection.Clock, () => connection.Completion.IsCompleted);

        await connection.WaitForCompletionAsync();
    }

    [Test]
    public async Task Lost_wake_of_the_writer_is_made_up_for()
    {
        var hasMemory = false;
        var pipe = new Pipe();
        var outbox = new ConnectionOutbox(TimeProvider.System, new FakeMemoryBudget(), () => { }, NullLogger.Instance, "c1", item =>
            hasMemory && ThreadPool.UnsafeQueueUserWorkItem(item, preferLocal: false));
        var writer = outbox.RunWriterAsync(pipe.Writer);
        await Assert.That(outbox.RetryLostWake()).IsTrue();

        outbox.SendBytes("frame"u8);
        await Assert.That(outbox.RetryLostWake()).IsFalse();
        await Assert.That(pipe.Reader.TryRead(out _)).IsFalse();

        hasMemory = true;
        await Assert.That(outbox.RetryLostWake()).IsTrue();
        var result = await pipe.Reader.ReadAsync().AsTask().WaitAsync(TestWait.Limit);
        await Assert.That(Encoding.ASCII.GetString(result.Buffer)).IsEqualTo("frame");
        pipe.Reader.AdvanceTo(result.Buffer.End);

        outbox.Complete();
        await Assert.That(await writer.WaitAsync(TestWait.Limit)).IsNull();
    }

    // Waiting needs no memory, so there is nothing that could fail.
    [Test]
    public async Task Waiting_for_other_connections_allocates_nothing()
    {
        var budget = new FakeMemoryBudget { Limit = 64 * 1024 * 1024 };
        var queued = new List<IThreadPoolWorkItem>();
        var shared = new SharedConnectionMemory(budget, item =>
        {
            queued.Add(item);
            return true;
        });
        queued.EnsureCapacity(10);
        shared.Add(shared.MaxBytes);
        var total = new UnsettledTotal(shared);
        total.Change(UnsettledTotal.LowestMax);
        var session = new SessionWindow(channel: 0, nextIncomingId: 0, remoteIncomingWindow: 100, total);
        var wakes = 0;
        var outbox = new ConnectionOutbox(TimeProvider.System, budget, () => wakes++, NullLogger.Instance, "c1");
        await Assert.That(MustWait()).IsTrue();
        shared.RemoveWaiting(outbox);
        outbox.OnOthersMadeRoom();

        var before = GC.GetAllocatedBytesForCurrentThread();
        var mustWait = MustWait();
        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

        await Assert.That(mustWait).IsTrue();
        await Assert.That(shared.WaitingCount).IsEqualTo(1);
        await Assert.That(outbox.IsWaitingForOthers).IsTrue();
        await Assert.That(allocated).IsEqualTo(0);

        bool MustWait()
        {
            lock (outbox.Lock)
            {
                return session.MustWaitForUnsettled(outbox);
            }
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Connections_that_could_not_be_woken_are_woken_by_the_next_release_or_timer(bool isTimer)
    {
        var hasMemory = false;
        var queued = new Queue<IThreadPoolWorkItem>();
        var shared = new SharedConnectionMemory(new FakeMemoryBudget { Limit = 64 * 1024 * 1024 }, item =>
        {
            if (hasMemory)
            {
                queued.Enqueue(item);
            }

            return hasMemory;
        });
        shared.Add(shared.MaxBytes);
        var outboxes = Enumerable.Range(0, 3)
            .Select(_ => new ConnectionOutbox(TimeProvider.System, new FakeMemoryBudget(), () => { }, NullLogger.Instance, "c1")).ToArray();
        foreach (var outbox in outboxes)
        {
            outbox.IsWaitingForOthers = true;
            shared.AddWaiting(outbox);
        }

        shared.RemoveWaiting(outboxes[1]);
        shared.RemoveWaiting(outboxes[1]);
        await Assert.That(shared.WaitingCount).IsEqualTo(2);

        shared.Release(1);
        await Assert.That(shared.WaitingCount).IsEqualTo(2);

        // This one does not cross the limit, which only the first did.
        hasMemory = true;
        for (var i = 0; i < 2; i++)
        {
            if (isTimer)
            {
                shared.RetryLostWake();
            }
            else
            {
                shared.Release(1);
            }
        }

        queued.Dequeue().Execute();

        await Assert.That(queued).IsEmpty();
        await Assert.That(shared.WaitingCount).IsEqualTo(0);
        await Assert.That(string.Join(' ', outboxes.Select(outbox => outbox.IsWaitingForOthers))).IsEqualTo("False True False");
    }

    [Test]
    [Arguments("send")]
    [Arguments("settle")]
    [Arguments("drain")]
    [Arguments("detach")]
    [Arguments("grant")]
    public async Task Link_without_memory_ends_its_session_and_does_not_throw(string call)
    {
        var failures = 0;
        for (var number = 1; ; number++)
        {
            var server = await new LinkServer { AcceptsAtOnce = false }.BeginAsync();
            await server.SendAsync(Frames.Begin(1));
            await server.Received.ReadAsync(AmqpDescriptor.Begin);
            var inbox = await server.OpenSenderAsync(0);
            var feed = await server.OpenReceiverAsync(1);
            await server.SendAsync(Frames.Credit(1, credit: 10), Frames.Transfer(0, 0, "t", [1]));
            await server.ExpectNothingElseAsync();
            var isSent = false;
            Exception? thrown = null;

            // Called on this thread, as the broker does for the client of another connection.
            var hasFailed = AllocationFault.Run(number, () =>
            {
                try
                {
                    switch (call)
                    {
                        case "send":
                            isSent = feed.Link.TrySend(new LinkTransfer { DeliveryTag = "m"u8, Payload = new byte[] { 1 } });
                            break;
                        case "settle":
                            inbox.Link.Settle(0, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
                            break;
                        case "drain":
                            feed.Link.CompleteDrain();
                            break;
                        case "detach":
                            feed.Link.Detach(new AmqpErrorInfo("amqp:not-found", "Gone."));
                            break;
                        default:
                            inbox.Link.GrantCredit(1);
                            break;
                    }
                }
                catch (Exception exception)
                {
                    thrown = exception;
                }
            });
            await Assert.That(thrown).IsNull();
            if (!hasFailed)
            {
                break;
            }

            failures++;
            await Assert.That(isSent).IsFalse();
            var end = await server.Received.ReadAsync(AmqpDescriptor.End);
            await Assert.That(end.Channel).IsEqualTo((ushort)0);
            await Assert.That(end.Condition).IsEqualTo(Condition);
            await Assert.That((inbox.DetachedCalls, feed.DetachedCalls)).IsEqualTo((1, 1));
            await Assert.That(server.Memory.Used).IsEqualTo(0);

            // The other session goes on.
            await server.SendAsync(Frames.Flow(echo: true, channel: 1));
            await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Flow)).Channel).IsEqualTo((ushort)1);
        }

        await Assert.That(failures).IsGreaterThan(0);
    }

    // The connection waits for the answer, so nothing between the resolver and the read loop may fail.
    [Test]
    public async Task Answer_of_a_resolver_reaches_the_read_loop_without_an_allocation()
    {
        var answers = new ConcurrentQueue<TaskCompletionSource<LinkAttachResult>>();
        var server = await new LinkServer
        {
            Answer = (_, _) =>
            {
                var answer = new TaskCompletionSource<LinkAttachResult>();
                answers.Enqueue(answer);
                return new(answer.Task);
            },
        }.BeginAsync();
        long allocated = 0;
        for (var i = 0u; i < 3; i++)
        {
            await server.SendAsync(Frames.Attach(i, isReceiver: true, name: $"link-{i}"));
            await server.ExpectAttachesAsync((int)i + 1);
            await server.ExpectNothingElseAsync();
            var endpoint = new RecordingOutgoingLink();
            var result = new LinkAttachResult { Outgoing = endpoint };
            var answer = answers.Last();

            // The continuation runs on this thread. The first rounds also load code.
            var before = GC.GetAllocatedBytesForCurrentThread();
            answer.SetResult(result);
            allocated = GC.GetAllocatedBytesForCurrentThread() - before;
            await server.Received.ReadAsync(AmqpDescriptor.Attach);
        }

        await Assert.That(allocated).IsEqualTo(0);
        server.Connection.Disconnect();
        await server.Connection.WaitForCompletionAsync();
    }

    private sealed class Queue(SessionWindow session, uint handle) : TransferQueue(session, handle)
    {
        public int WritableCalls { get; private set; }

        protected internal override void OnWritable() => WritableCalls++;
    }

    /// <summary>An outbox with one session, whose writer runs only on request.</summary>
    private sealed class Outbox
    {
        private readonly Pipe _pipe = new();

        public Outbox(uint window = 100)
        {
            Total = new UnsettledTotal(new SharedConnectionMemory(Memory));
            Connection = new ConnectionOutbox(TimeProvider.System, Memory, () => { }, NullLogger.Instance, "c1");
            Connection.SetMaxFrameSize(65_536);
            Session = new SessionWindow(channel: 0, nextIncomingId: 0, remoteIncomingWindow: window, Total);
        }

        public FakeMemoryBudget Memory { get; } = new();

        public UnsettledTotal Total { get; }

        public ConnectionOutbox Connection { get; }

        public SessionWindow Session { get; }

        public bool TrySend(TransferQueue link, string text, bool settled = false)
        {
            var bytes = Encoding.ASCII.GetBytes(text);
            return Connection.TryEnqueue(link, new LinkTransfer { DeliveryTag = bytes, Payload = bytes, Settled = settled });
        }

        /// <summary>Writes what is queued, and returns the tags in their order.</summary>
        public async Task<string> WriteAsync(int count)
        {
            var writer = Connection.RunWriterAsync(_pipe.Writer);
            var received = new FrameStream(_pipe.Reader);
            var tags = new List<string>();
            while (tags.Count < count)
            {
                tags.Add((await received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().Tag!);
            }

            _ = writer;
            return string.Join(' ', tags);
        }

        public void EndSession() => Connection.StopSession(Session);
    }
}

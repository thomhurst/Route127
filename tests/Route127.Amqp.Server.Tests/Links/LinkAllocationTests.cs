using System.IO.Pipelines;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Amqp.Server.Links;
using Route127.Testing;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>Messages of one frame need no memory of their own in the engine.</summary>
public class LinkAllocationTests
{
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    public async Task Sending_and_settling_a_message_does_not_allocate(bool countsDeliveries, bool countsWhileQueued)
    {
        // Each counted message fills a block of the budget, so that it adds and releases one.
        var bench = new Bench(isReceiver: true)
        {
            CountsDeliveries = countsDeliveries,
            Payload = new byte[countsWhileQueued ? ConnectionOutbox.CountedBlockSize : 1000],
        };
        var accepted = AmqpAccepted.Encoded.ToArray();
        var dispositions = Enumerable.Range(0, SteppingWriter.Steps).Select(i => Frames.Disposition((uint)i, null, accepted)).ToArray();
        var next = 0;

        // One message is sent, written, accepted by the client and settled by the endpoint.
        await Assert.That(await bench.MeasureAsync(() =>
        {
            if (next > 0)
            {
                bench.Session.OnDisposition(dispositions[next - 1].AsSpan(8));
            }

            next++;
            if (!bench.Link.TrySend(new LinkTransfer
                {
                    DeliveryTag = "0123456789abcdef"u8, Prefix = "prefix"u8, Payload = bench.Payload, CountsWhileQueued = countsWhileQueued,
                }))
            {
                throw new InvalidOperationException("The delivery was refused.");
            }
        })).IsEqualTo(0);

        // The last one is not settled.
        await Assert.That(bench.Settled).IsEqualTo(next - 1);
        await Assert.That(bench.Delivered).IsEqualTo(countsDeliveries ? next : 0);
        await Assert.That(bench.Memory.Calls).IsEqualTo(countsWhileQueued ? 2 * next : 0);
    }

    [Test]
    public async Task Receiving_and_settling_a_message_does_not_allocate()
    {
        var bench = new Bench(isReceiver: false);
        var transfer = Frames.Transfer(0, 0x0100_0000, "tag", bench.Payload.ToArray());
        var messages = 0;

        await Assert.That(await bench.MeasureAsync(() =>
        {
            messages++;
            bench.Session.OnTransfer(transfer.AsSpan(8));
        })).IsEqualTo(0);

        await Assert.That(bench.Settled).IsEqualTo(messages);
        await Assert.That(bench.Memory.Calls).IsEqualTo(0);
    }

    /// <summary>A link whose read loop and writer both run on the thread of the test.</summary>
    private sealed class Bench : ILinkEndpointResolver, IIncomingLink, IOutgoingLink, ILinkObserver
    {
        private readonly AmqpConnection _connection;

        public Bench(bool isReceiver)
        {
            var host = new AmqpConnectionHost(
                new AmqpServerIdentity("Test", "1"), Memory, TimeProvider.System, NullLogger.Instance, session => new LinkRegistry(session, this));
            _connection = new AmqpConnection(host, new DuplexPipePair().Server, new ConnectionInfo("c1", null, false, false));
            Session = new AmqpSession(_connection, 0, new AmqpBegin { IncomingWindow = int.MaxValue });
            Session.OnAttach(Frames.Attach(0, isReceiver).AsSpan(8));
            if (isReceiver)
            {
                Session.OnFlow(Frames.Credit(0, int.MaxValue, incomingWindow: int.MaxValue).AsSpan(8));
            }
        }

        public FakeMemoryBudget Memory { get; } = new();

        public AmqpSession Session { get; }

        public IAmqpLink Link { get; private set; } = null!;

        public ReadOnlyMemory<byte> Payload { get; init; } = new byte[1000];

        public int Settled { get; private set; }

        public bool CountsDeliveries { get; init; }

        public int Delivered { get; private set; }

        public ValueTask<LinkAttachResult> AttachAsync(AttachContext context, CancellationToken ct)
        {
            Link = context.Link;
            context.Link.GrantCredit(1000);
            return new(context.Direction == LinkDirection.Outgoing
                ? new LinkAttachResult { Outgoing = this, Observer = this }
                : new LinkAttachResult { Incoming = this, MaxMessageSize = 100_000 });
        }

        /// <summary>Returns the smallest number of bytes that a batch of steps and the writing of their frames allocated.</summary>
        public async Task<long> MeasureAsync(Action step)
        {
            var output = new SteppingWriter(step);
            await Assert.That(await _connection.Outbox.RunWriterAsync(output)).IsNull();
            return output.Smallest;
        }

        public void OnMessage(in IncomingDelivery delivery)
        {
            Settled++;
            Link.Settle(delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        }

        public void OnDisposition(uint deliveryId, ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome)
        {
            Settled++;
            Link.Settle(deliveryId, outcome);
        }

        public void OnDelivered(int count) => Delivered += count;

        public void OnRefused(MessageRefusal reason)
        {
        }

        public void OnFlow(uint credit, bool drain)
        {
        }

        public void OnWritable()
        {
        }

        public void OnDetached()
        {
        }
    }

    /// <summary>
    /// Runs the next step in each flush, so that the writer always finds something to write and never leaves the thread.
    /// </summary>
    private sealed class SteppingWriter(Action step) : PipeWriter
    {
        public const int Steps = 6 * BatchSize;

        private const int BatchSize = 1000;

        private readonly byte[] _buffer = new byte[100_000];
        private int _steps;
        private long _before;

        public long Smallest { get; private set; } = long.MaxValue;

        public override void Advance(int bytes)
        {
        }

        public override Memory<byte> GetMemory(int sizeHint = 0) => _buffer;

        public override Span<byte> GetSpan(int sizeHint = 0) => _buffer;

        public override void CancelPendingFlush()
        {
        }

        public override void Complete(Exception? exception = null)
        {
        }

        public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
        {
            if (_steps % BatchSize == 0)
            {
                // The first batch fills the pools and buffers. The smallest of the others counts, as in Allocations.Measure.
                var now = GC.GetAllocatedBytesForCurrentThread();
                if (_steps > BatchSize)
                {
                    Smallest = Math.Min(Smallest, now - _before);
                }

                _before = GC.GetAllocatedBytesForCurrentThread();
            }

            if (_steps == Steps)
            {
                return new(new FlushResult(isCanceled: false, isCompleted: true));
            }

            _steps++;
            step();
            return new(new FlushResult(isCanceled: false, isCompleted: false));
        }
    }
}

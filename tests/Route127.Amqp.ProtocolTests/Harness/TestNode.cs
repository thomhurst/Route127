using System.Collections.Concurrent;
using System.Text;
using Route127.Amqp.Server;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.ProtocolTests;

/// <summary>The outcome that a client gave a message.</summary>
internal readonly record struct ClientOutcome(uint DeliveryId, OutcomeKind Kind, bool UndeliverableHere);

/// <summary>
/// Takes the place of the broker. Every link leads here. It keeps what clients send, and gives receivers what a test puts here.
/// </summary>
internal sealed class TestNode : ILinkEndpointResolver
{
    private readonly Lock _lock = new();
    private readonly Queue<byte[]> _available = new();
    private readonly SemaphoreSlim _attached = new(0);
    private int _sent;
    private int _attachCount;

    // $cbs and $management, which send a response for each message instead of the messages of the queue.
    private readonly Lazy<TestNode> _requestNode = new(static () => new TestNode { IsRequestNode = true });
    private readonly List<IAmqpLink> _receivers = [];

    /// <summary>The credit of a client that sends.</summary>
    public uint Credit { get; init; } = 100;

    public ulong MaxMessageSize { get; init; } = 1_048_576;

    private bool IsRequestNode { get; init; }

    /// <summary>The messages that were accepted.</summary>
    public ConcurrentQueue<RecordedMessage> Messages { get; } = new();

    /// <summary>The outcomes of clients that receive.</summary>
    public ConcurrentQueue<ClientOutcome> Outcomes { get; } = new();

    /// <summary>The number of links that clients have attached.</summary>
    public int AttachCount => Volatile.Read(ref _attachCount);

    /// <summary>The number of messages that were given to clients, with the responses.</summary>
    public int Sent => Volatile.Read(ref _sent) + (_requestNode.IsValueCreated ? _requestNode.Value.Sent : 0);

    /// <summary>The data of the accepted messages as text, in their order.</summary>
    public string Texts => string.Join(' ', Messages.Select(message => Encoding.UTF8.GetString(message.Payload.AsSpan(8))));

    /// <summary>Waits until clients have attached this many links since the last call.</summary>
    public async Task WaitForAttachesAsync(int count)
    {
        for (var i = 0; i < count; i++)
        {
            if (!await _attached.WaitAsync(TestWait.Limit))
            {
                throw new ProtocolException($"Waited for {count} links, but only {i} were attached.");
            }
        }
    }

    /// <summary>Adds messages before a receiver asks for them.</summary>
    public void Put(params string[] texts)
    {
        foreach (var text in texts)
        {
            Put(Frames.Message(text));
        }
    }

    public void Put(byte[] message)
    {
        lock (_lock)
        {
            _available.Enqueue(message);
        }
    }

    public ValueTask<LinkAttachResult> AttachAsync(AttachContext context, CancellationToken ct)
    {
        Interlocked.Increment(ref _attachCount);
        _attached.Release();
        var isRequestNode = context.Address is { } address && address[(address.LastIndexOf('/') + 1)..].StartsWith('$');
        var node = isRequestNode ? _requestNode.Value : this;
        if (context.Direction == LinkDirection.Outgoing)
        {
            node.AddReceiver(context.Link);
            return new(new LinkAttachResult { Outgoing = new Sender(node, context.Link) });
        }

        context.Link.GrantCredit(Credit);
        return new(new LinkAttachResult { Incoming = new Receiver(node, context.Link), MaxMessageSize = MaxMessageSize });
    }

    private void AddReceiver(IAmqpLink link)
    {
        lock (_lock)
        {
            _receivers.Insert(0, link);
        }
    }

    /// <summary>Gives a response to the newest link that can take it. Its content does not matter here.</summary>
    private void Respond()
    {
        IAmqpLink[] receivers;
        lock (_lock)
        {
            receivers = [.. _receivers];
        }

        Put("response");
        foreach (var receiver in receivers)
        {
            SendTo(receiver);
        }
    }

    private void SendTo(IAmqpLink link)
    {
        lock (_lock)
        {
            while (_available.TryPeek(out var message))
            {
                if (!link.TrySend(new LinkTransfer { DeliveryTag = Encoding.ASCII.GetBytes($"{_sent}"), Payload = message }))
                {
                    return;
                }

                _available.Dequeue();
                _sent++;
            }
        }
    }

    private sealed class Receiver(TestNode node, IAmqpLink link) : IIncomingLink
    {
        public void OnMessage(in IncomingDelivery delivery)
        {
            try
            {
                SectionScanner.Scan(delivery.Payload);
            }
            catch (AmqpDecodeException exception)
            {
                // What the protocol layer does with a message that it cannot read: see issue #16.
                link.Settle(
                    delivery.DeliveryId,
                    new DeliveryOutcome { Kind = OutcomeKind.Rejected, Error = new AmqpErrorInfo("amqp:decode-error", exception.Message) });
                return;
            }

            node.Messages.Enqueue(new RecordedMessage(
                delivery.DeliveryId,
                delivery.MessageFormat,
                delivery.Settled,
                delivery.DeliveryTag.ToArray(),
                delivery.TransactionId.ToArray(),
                delivery.Payload.ToArray()));
            link.Settle(delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
            if (node.IsRequestNode)
            {
                node.Respond();
            }
        }

        public void OnDetached()
        {
        }
    }

    private sealed class Sender(TestNode node, IAmqpLink link) : IOutgoingLink
    {
        public void OnFlow(uint credit, bool drain)
        {
            node.SendTo(link);
            if (drain)
            {
                link.CompleteDrain();
            }
        }

        public void OnDisposition(uint deliveryId, ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome)
        {
            node.Outcomes.Enqueue(new ClientOutcome(deliveryId, outcome.Kind, outcome.UndeliverableHere));
            link.Settle(deliveryId, new DeliveryOutcome { Kind = outcome.Kind });
        }

        public void OnWritable() => node.SendTo(link);

        public void OnDetached()
        {
        }
    }
}

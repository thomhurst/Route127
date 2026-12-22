using System.Collections.Concurrent;
using Amqp;
using Amqp.Framing;
using Amqp.Handler;
using Amqp.Listener;
using Amqp.Sasl;
using Amqp.Types;

namespace Route127.Bench.SampleServer;

/// <summary>
/// The smallest server that the real Service Bus SDK can send to and receive from: one queue and one topic with ten
/// subscriptions. It exists to test the benchmark tools before Route127 has a broker. It has no lock expiry, sessions
/// or management, and says nothing about how Service Bus behaves.
/// </summary>
internal sealed class FakeServiceBus : ILinkProcessor, IRequestProcessor, IDisposable
{
    public const string Queue = "bench-queue";
    public const string Topic = "bench-topic";

    /// <summary>The message format that the SDK gives to a batch. Each data section of it is one encoded message.</summary>
    private const uint BatchFormat = 0x80013700;

    private readonly ContainerHost _host;
    private readonly Dictionary<string, FakeEntity[]> _targets;
    private readonly Dictionary<string, FakeEntity> _sources;

    private readonly Error? _refusal;

    /// <param name="refusal">The error for every link, or null to accept links.</param>
    public FakeServiceBus(string address, int port, Error? refusal = null)
    {
        _refusal = refusal;
        var queue = new FakeEntity();
        var subscriptions = Enumerable.Range(0, 10).ToDictionary(index => $"{Topic}/Subscriptions/sub-{index}", _ => new FakeEntity());
        _targets = new(StringComparer.OrdinalIgnoreCase) { [Queue] = [queue], [Topic] = [.. subscriptions.Values] };
        _sources = new(subscriptions, StringComparer.OrdinalIgnoreCase) { [Queue] = queue };

        _host = new ContainerHost(new Address(address, port, null, null, "/", "amqp"));
        var listener = _host.Listeners[0];

        // The SDK names its own mechanism, and then authenticates through the $cbs node.
        listener.SASL.EnableMechanism("MSSBCBS", SaslProfile.Anonymous);
        listener.HandlerFactory = _ => new LockTokenHandler();
        _host.RegisterRequestProcessor("$cbs", this);
        _host.RegisterLinkProcessor(this);
        _host.Open();
    }

    public void Dispose() => _host.Close();

    int IRequestProcessor.Credit => 100;

    /// <summary>Accepts every token.</summary>
    void IRequestProcessor.Process(RequestContext context) => context.Complete(new Message
    {
        ApplicationProperties = new ApplicationProperties { ["status-code"] = 202, ["status-description"] = "Accepted" },
    });

    void ILinkProcessor.Process(AttachContext context)
    {
        if (_refusal is not null)
        {
            context.Complete(_refusal);
            return;
        }

        var attach = context.Attach;
        if (context.Link.Role)
        {
            if (_targets.TryGetValue(NameOf(((Target)attach.Target).Address), out var entities))
            {
                attach.MaxMessageSize = 256 * 1_024;
                context.Complete(new IncomingLink(entities), 1_000);
                return;
            }
        }
        else if (_sources.TryGetValue(NameOf(((Source)attach.Source).Address), out var entity))
        {
            if (((Source)attach.Source).FilterSet?.ContainsKey(new Symbol("com.microsoft:session-filter")) == true)
            {
                context.Complete(new Error(ErrorCode.NotImplemented) { Description = "Sessions are not supported." });
                return;
            }

            context.Complete(new OutgoingLink(entity, context.Link), 0);
            return;
        }

        context.Complete(new Error(ErrorCode.NotFound) { Description = "The messaging entity could not be found." });
    }

    /// <summary>The SDK sends the path of the entity's URI, which starts with a slash.</summary>
    private static string NameOf(string address) => address.TrimStart('/');

    /// <summary>The SDK reads the lock token of a message from its delivery tag, which must have 16 bytes.</summary>
    private sealed class LockTokenHandler : IHandler
    {
        public bool CanHandle(EventId id) => id == EventId.SendDelivery;

        public void Handle(Event protocolEvent)
        {
            if (protocolEvent.Id == EventId.SendDelivery)
            {
                ((IDelivery)protocolEvent.Context).Tag = Guid.NewGuid().ToByteArray();
            }
        }
    }

    private sealed class IncomingLink(FakeEntity[] entities) : LinkEndpoint
    {
        public override void OnMessage(MessageContext messageContext)
        {
            foreach (var message in Unpack(messageContext.Message))
            {
                foreach (var entity in entities)
                {
                    entity.Enqueue(message);
                }
            }

            messageContext.Complete();
        }

        public override void OnFlow(FlowContext flowContext)
        {
        }

        public override void OnDisposition(DispositionContext dispositionContext)
        {
        }

        private static IEnumerable<byte[]> Unpack(Message message)
        {
            if (message.Format != BatchFormat)
            {
                return [EncodeWithLock(message)];
            }

            var encoded = message.BodySection switch
            {
                DataList list => Enumerable.Range(0, list.Count).Select(index => list[index].Binary),
                Data data => [data.Binary],
                _ => throw new InvalidOperationException("A batch must have data sections."),
            };
            return encoded.Select(bytes => EncodeWithLock(Message.Decode(new ByteBuffer(bytes, 0, bytes.Length, bytes.Length))));
        }

        /// <summary>Without a time in the future, the processors of the SDK renew the lock at once.</summary>
        private static byte[] EncodeWithLock(Message message)
        {
            message.MessageAnnotations ??= new MessageAnnotations();
            message.MessageAnnotations[new Symbol("x-opt-locked-until")] = DateTime.UtcNow.AddHours(1);
            var buffer = message.Encode();
            return buffer.Buffer.AsSpan(buffer.Offset, buffer.Length).ToArray();
        }
    }

    private sealed class OutgoingLink : LinkEndpoint
    {
        private readonly FakeEntity _entity;
        private readonly ListenerLink _link;
        private readonly ConcurrentDictionary<Message, byte[]> _locked = new(ReferenceEqualityComparer.Instance);

        // AMQPNetLite reports only by how much the credit changed, and starts counting from zero after a flow that
        // changes nothing. These fields follow that.
        private long _credit;
        private bool _countRestarted;
        private long _sentSinceRestart;
        private bool _closed;

        public OutgoingLink(FakeEntity entity, ListenerLink link)
        {
            _entity = entity;
            _link = link;
        }

        /// <summary>Called under the lock of the entity.</summary>
        public bool TrySend(byte[] encoded)
        {
            if (_credit <= 0 || _closed)
            {
                return false;
            }

            var message = new Message();
            if (!_link.SettleOnSend)
            {
                _locked[message] = encoded;
            }

            try
            {
                _link.SendMessage(message, new ByteBuffer(encoded, 0, encoded.Length, encoded.Length));
            }
            catch (AmqpException)
            {
                // The link is closing.
                _locked.TryRemove(message, out _);
                _closed = true;
                return false;
            }

            _credit--;
            _sentSinceRestart++;
            return true;
        }

        public override void OnFlow(FlowContext flowContext)
        {
            lock (_entity.Lock)
            {
                if (flowContext.Messages > 0)
                {
                    _credit = flowContext.Messages + (_countRestarted ? -_sentSinceRestart : _credit);
                    _countRestarted = false;
                }
                else
                {
                    _credit = Math.Max(0, _credit + flowContext.Messages);
                    _countRestarted = true;
                    _sentSinceRestart = 0;
                }

                _entity.Attach(this);
                if (_link.IsDraining)
                {
                    _credit = 0;
                    _countRestarted = false;
                    _link.CompleteDrain();
                }
            }
        }

        public override void OnDisposition(DispositionContext dispositionContext)
        {
            if (_locked.TryRemove(dispositionContext.Message, out var encoded) && dispositionContext.DeliveryState is not Accepted)
            {
                _entity.Enqueue(encoded);
            }

            if (!dispositionContext.Settled)
            {
                dispositionContext.Complete();
            }
        }

        public override void OnLinkClosed(ListenerLink link, Error error)
        {
            lock (_entity.Lock)
            {
                _closed = true;
                _entity.Detach(this);
            }
        }
    }

    private sealed class FakeEntity
    {
        private readonly Queue<byte[]> _messages = new();
        private readonly LinkedList<OutgoingLink> _links = new();

        public Lock Lock { get; } = new();

        public void Enqueue(byte[] message)
        {
            lock (Lock)
            {
                _messages.Enqueue(message);
                Deliver();
            }
        }

        public void Attach(OutgoingLink link)
        {
            if (!_links.Contains(link))
            {
                _links.AddLast(link);
            }

            Deliver();
        }

        public void Detach(OutgoingLink link) => _links.Remove(link);

        /// <summary>Gives each waiting message to the next link with credit, in turn.</summary>
        private void Deliver()
        {
            var refused = 0;
            while (_messages.Count > 0 && refused < _links.Count)
            {
                var link = _links.First!;
                _links.RemoveFirst();
                _links.AddLast(link);
                if (link.Value.TrySend(_messages.Peek()))
                {
                    _messages.Dequeue();
                    refused = 0;
                }
                else
                {
                    refused++;
                }
            }
        }
    }
}

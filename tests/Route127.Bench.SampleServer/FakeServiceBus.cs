using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using Microsoft.Azure.Amqp;
using Microsoft.Azure.Amqp.Encoding;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Sasl;
using Microsoft.Azure.Amqp.Transport;

namespace Route127.Bench.SampleServer;

/// <summary>
/// The smallest server that the real Service Bus SDK can send to and receive from: one queue and one topic with ten
/// subscriptions. It exists to test the benchmark tools before Route127 has a broker. It has no lock expiry, sessions
/// or management, and says nothing about how Service Bus behaves.
/// </summary>
/// <remarks>
/// It uses the AMQP library of the SDK, because AMQPNetLite 2.5.5 can stop sending to this client. The SDK announces an
/// incoming window of 4294967295. AMQPNetLite counts a transfer only after it has written it, so when the answer of the
/// client is faster than that count, its window becomes 0 and later messages wait for a flow frame that never comes.
/// </remarks>
internal sealed class FakeServiceBus : IRuntimeProvider, IDisposable
{
    public const string Queue = "bench-queue";
    public const string Topic = "bench-topic";

    /// <summary>How many ports <see cref="StartOnFreePort"/> tries.</summary>
    public const int MaxPortAttempts = 10;

    private const string Cbs = "$cbs";

    /// <summary>
    /// Held from the choice of a port until the server listens on it. The library lets sockets share a port, so without
    /// this two servers that choose the same port would both start, and each would get some of the connections.
    /// </summary>
    private static readonly Lock PortChoice = new();

    /// <summary>The message format that the SDK gives to a batch. Each data section of it is one encoded message.</summary>
    private const uint BatchFormat = 0x80013700;

    private readonly AmqpConnectionListener _listener;
    private readonly Dictionary<string, FakeEntity[]> _targets;
    private readonly Dictionary<string, FakeEntity> _sources;
    private readonly ConcurrentDictionary<(AmqpSession Session, string Address), SendingAmqpLink> _cbsReplies = new();
    private readonly string? _refusal;

    /// <summary>Listens on every address of the machine.</summary>
    /// <param name="refusal">The error condition for every link, or null to accept links.</param>
    public FakeServiceBus(int port, string? refusal = null)
    {
        Port = port;
        _refusal = refusal;
        var queue = new FakeEntity();
        var subscriptions = Enumerable.Range(0, 10).ToDictionary(index => $"{Topic}/Subscriptions/sub-{index}", _ => new FakeEntity());
        _targets = new(StringComparer.OrdinalIgnoreCase) { [Queue] = [queue], [Topic] = [.. subscriptions.Values] };
        _sources = new(subscriptions, StringComparer.OrdinalIgnoreCase) { [Queue] = queue };

        // The SDK names its own mechanism, and then authenticates through the $cbs node.
        var sasl = new SaslTransportProvider();
        sasl.Versions.Add(new AmqpVersion(1, 0, 0));
        sasl.AddHandler(new SaslAnonymousHandler("MSSBCBS"));
        var settings = new AmqpSettings { RuntimeProvider = this };
        settings.TransportProviders.Add(sasl);

        // For every other host, also an IP address, the library first looks up the name of the machine. That fails in a
        // container without a network.
        _listener = new AmqpConnectionListener(
            [$"amqp://localhost:{port}"], settings, new AmqpConnectionSettings { ContainerId = nameof(FakeServiceBus) });
        try
        {
            _listener.Open();
        }
        catch
        {
            // The library binds IPv4 first, and keeps that socket when IPv6 fails.
            _listener.Close();
            throw;
        }
    }

    public int Port { get; }

    /// <summary>Starts a server on a port that nothing uses, and tries another port when one is taken in the meantime.</summary>
    /// <remarks>The library cannot report a port that the operating system assigns to it.</remarks>
    /// <param name="refusal">The error condition for every link, or null to accept links.</param>
    /// <param name="choosePort">Replaces the choice of a port in the tests of this method.</param>
    public static FakeServiceBus StartOnFreePort(string? refusal = null, Func<int>? choosePort = null)
    {
        choosePort ??= FindFreePort;
        lock (PortChoice)
        {
            for (var attempt = 1; ; attempt++)
            {
                try
                {
                    return new FakeServiceBus(choosePort(), refusal);
                }
                catch (SocketException exception) when (
                    exception.SocketErrorCode == SocketError.AddressAlreadyInUse && attempt < MaxPortAttempts)
                {
                }
            }
        }
    }

    /// <summary>Looks on every IPv4 address, like the server. A port can be free on one address and taken on another.</summary>
    private static int FindFreePort()
    {
        using var listener = new TcpListener(IPAddress.Any, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    public void Dispose() => _listener.Close();

    AmqpConnection IConnectionFactory.CreateConnection(
        TransportBase transport, ProtocolHeader protocolHeader, bool isInitiator, AmqpSettings amqpSettings, AmqpConnectionSettings connectionSettings) =>
        new(transport, protocolHeader, isInitiator, amqpSettings, connectionSettings);

    /// <summary>The library creates the sessions that a client begins.</summary>
    AmqpSession ISessionFactory.CreateSession(AmqpConnection connection, AmqpSessionSettings settings) => throw new NotSupportedException();

    AmqpLink ILinkFactory.CreateLink(AmqpSession session, AmqpLinkSettings settings)
    {
        if (settings.Role == true)
        {
            settings.MaxMessageSize = 256 * 1_024;
            return new ReceivingAmqpLink(session, settings);
        }

        return new SendingAmqpLink(session, settings);
    }

    /// <summary>The library refuses the link with the error of an <see cref="AmqpException"/>.</summary>
    IAsyncResult ILinkFactory.BeginOpenLink(AmqpLink link, TimeSpan timeout, AsyncCallback callback, object state)
    {
        if (link is ReceivingAmqpLink receiver)
        {
            OpenTarget(receiver, NameOf(((Target)link.Settings.Target).Address));
        }
        else
        {
            OpenSource((SendingAmqpLink)link, (Source)link.Settings.Source);
        }

        var opened = new TaskCompletionSource(state);
        opened.SetResult();
        callback(opened.Task);
        return opened.Task;
    }

    void ILinkFactory.EndOpenLink(IAsyncResult result)
    {
    }

    private void OpenTarget(ReceivingAmqpLink link, string name)
    {
        if (name == Cbs)
        {
            link.RegisterMessageListener(request => AcceptToken(link, request));
            return;
        }

        RefuseIfAsked();
        var entities = _targets.GetValueOrDefault(name) ?? throw NotFound();
        link.RegisterMessageListener(message =>
        {
            foreach (var encoded in Unpack(message))
            {
                foreach (var entity in entities)
                {
                    entity.Enqueue(encoded);
                }
            }

            link.AcceptMessage(message, settled: true, batchable: false);
            message.Dispose();
        });
    }

    private void OpenSource(SendingAmqpLink link, Source source)
    {
        var name = NameOf(source.Address);
        if (name == Cbs)
        {
            var key = (link.Session, ((Target)link.Settings.Target).Address.ToString()!);
            _cbsReplies[key] = link;
            link.SafeAddClosed((_, _) => _cbsReplies.TryRemove(key, out var _));
            return;
        }

        RefuseIfAsked();
        var entity = _sources.GetValueOrDefault(name) ?? throw NotFound();
        if (source.FilterSet?.Any(filter => filter.Key.Key.ToString() == "com.microsoft:session-filter") == true)
        {
            throw new AmqpException(AmqpErrorCode.NotImplemented, "Sessions are not supported.");
        }

        var outgoing = new OutgoingLink(entity, link);
        link.RegisterDispositionListener(outgoing.OnDisposition);
        link.RegisterCreditListener((_, _, _) => entity.OnCredit(outgoing));
        link.SafeAddClosed((_, _) => entity.Detach(outgoing));
    }

    private void RefuseIfAsked()
    {
        if (_refusal is not null)
        {
            throw new AmqpException(_refusal, "The fake refuses every link.");
        }
    }

    private static AmqpException NotFound() => new(AmqpErrorCode.NotFound, "The messaging entity could not be found.");

    /// <summary>The SDK sends the path of the entity's URI, which starts with a slash.</summary>
    private static string NameOf(Address address) => address.ToString()!.TrimStart('/');

    /// <summary>Accepts every token.</summary>
    private void AcceptToken(ReceivingAmqpLink link, AmqpMessage request)
    {
        var response = AmqpMessage.Create();
        response.Properties.CorrelationId = request.Properties.MessageId;
        response.ApplicationProperties.Map["status-code"] = 202;
        response.ApplicationProperties.Map["status-description"] = "Accepted";
        if (_cbsReplies.TryGetValue((link.Session, request.Properties.ReplyTo.ToString()!), out var replies))
        {
            replies.SendMessageNoWait(response, NewTag(), default);
        }

        link.AcceptMessage(request, settled: true, batchable: false);
        request.Dispose();
    }

    private static ArraySegment<byte> NewTag() => new(Guid.NewGuid().ToByteArray());

    private static List<byte[]> Unpack(AmqpMessage message)
    {
        if (message.MessageFormat != BatchFormat)
        {
            return [EncodeWithLock(message)];
        }

        return [.. message.DataBody.Select(data =>
        {
            using var inner = AmqpMessage.CreateAmqpStreamMessage(new BufferListStream([(ArraySegment<byte>)data.Value]));
            return EncodeWithLock(inner);
        })];
    }

    /// <summary>Without a time in the future, the processors of the SDK renew the lock at once.</summary>
    private static byte[] EncodeWithLock(AmqpMessage message)
    {
        message.MessageAnnotations.Map[new AmqpSymbol("x-opt-locked-until")] = DateTime.UtcNow.AddHours(1);
        return [.. message.GetPayload().SelectMany(segment => segment)];
    }

    /// <summary>A link to a client that receives. The library counts its credit.</summary>
    private sealed class OutgoingLink(FakeEntity entity, SendingAmqpLink link)
    {
        /// <summary>The messages that the client has not settled. Only for code that holds the lock of the entity.</summary>
        private readonly Dictionary<Delivery, byte[]> _locked = new(ReferenceEqualityComparer.Instance);

        /// <summary>Returns false when the client has given no credit. Only for code that holds the lock of the entity.</summary>
        public bool TrySend(byte[] encoded)
        {
            if (link.IsClosing())
            {
                return false;
            }

            // Sends the bytes as they are. Without payloadInitialized, the library drops every section but the body.
            var message = AmqpMessage.CreateAmqpStreamMessage(new BufferListStream([new ArraySegment<byte>(encoded)]), payloadInitialized: true);
            message.DeliveryTag = NewTag();

            // First, because the client can settle the message before TrySendDelivery returns.
            var settles = link.Settings.SettleType != SettleMode.SettleOnSend;
            if (settles)
            {
                _locked.Add(message, encoded);
            }

            if (link.TrySendDelivery(message))
            {
                return true;
            }

            _locked.Remove(message);
            return false;
        }

        /// <summary>The library also calls this for each message that it sends settled.</summary>
        public void OnDisposition(Delivery delivery)
        {
            lock (entity.Lock)
            {
                if (_locked.Remove(delivery, out var encoded) && delivery.State is not Accepted)
                {
                    entity.Enqueue(encoded);
                }
            }

            if (!delivery.Settled)
            {
                link.DisposeDelivery(delivery, settled: true, delivery.State);
            }
        }

        /// <summary>Only for code that holds the lock of the entity.</summary>
        public byte[][] TakeLocked()
        {
            byte[][] messages = [.. _locked.Values];
            _locked.Clear();
            return messages;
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

        public void OnCredit(OutgoingLink link)
        {
            lock (Lock)
            {
                if (!_links.Contains(link))
                {
                    _links.AddLast(link);
                }

                Deliver();
            }
        }

        /// <summary>Gives the messages that the client did not settle to the other links.</summary>
        public void Detach(OutgoingLink link)
        {
            lock (Lock)
            {
                _links.Remove(link);
                foreach (var message in link.TakeLocked())
                {
                    _messages.Enqueue(message);
                }

                Deliver();
            }
        }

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

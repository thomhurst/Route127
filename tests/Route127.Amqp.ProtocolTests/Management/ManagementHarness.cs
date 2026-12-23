using System.Buffers;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Route127.Azure.Broker;
using Route127.Azure.Protocol;
using Route127.Testing;

namespace Route127.Amqp.ProtocolTests.Management;

/// <summary>
/// The real broker and protocol layer behind the engine, with the queue <c>orders</c>, the queue <c>sessions</c>, which requires
/// sessions, and the subscription <c>audit</c> of the topic <c>events</c>.
/// </summary>
internal sealed class ManagementHarness
{
    // Handles of the links. The numbers have no meaning.
    private const uint RequestHandle = 0;
    private const uint ReplyHandle = 1;
    private const uint SendHandle = 2;
    private const uint ReceiveHandle = 3;

    public ManagementHarness()
    {
        Broker = new Broker(
            new BrokerClocks(BrokerClock, ConnectionClock), new MessageRewriter(), new MessagePropertyReaderFactory(),
            FakeRuleCompiler.Returning(FakeRuleEvaluator.MatchAll()));
        Broker.Namespace.CreateQueue(new QueueDescription("orders") { LockDuration = TimeSpan.FromMinutes(1) });
        Broker.Namespace.CreateQueue(new QueueDescription("sessions") { LockDuration = TimeSpan.FromMinutes(1), RequiresSession = true });
        Broker.Namespace.CreateTopic(new TopicDescription("events"));
        Broker.Namespace.CreateSubscription(new SubscriptionDescription("events", "audit"), new RuleDescription("$Default", new TrueFilter()));
        Server = new ProtocolServer(new ServiceBusLinkResolver(Broker, Broker.Memory, new FakeTimeProvider(), NullLoggerFactory.Instance));
    }

    /// <summary>Starts at a time that is easy to find in encoded values: 0x0190_0000_0000 milliseconds.</summary>
    public FakeTimeProvider BrokerClock { get; } = new(DateTimeOffset.FromUnixTimeMilliseconds(0x0190_0000_0000));

    /// <summary>Measures how long a client waits for a session. It stands still unless a test advances it.</summary>
    public FakeTimeProvider ConnectionClock { get; } = new();

    public Broker Broker { get; }

    public ProtocolServer Server { get; }

    /// <summary>Opens a connection with a session.</summary>
    public async Task<ManagementClient> ConnectAsync()
    {
        var connection = Server.Connect();
        await connection.Client.BeginAsync(begin: Frames.Begin(incomingWindow: 100_000));
        return new ManagementClient(connection);
    }

    /// <summary>A client on channel 0.</summary>
    internal sealed class ManagementClient(ServerConnection connection)
    {
        private uint _nextDeliveryId;
        private uint _receivedDeliveryId;

        public ProtocolClient Protocol { get; } = connection.Client;

        /// <summary>Attaches the two links to a management address, and gives credit for the replies.</summary>
        public async Task AttachAsync(
            string address = "orders/$management", string requestName = "request", string replyName = "reply", string? replyTo = "reply-to",
            ulong? maxReplySize = null)
        {
            await Protocol.AttachSenderAsync(attach: AttachRequestLink(address, requestName));
            await Protocol.AttachReceiverAsync(attach: Frames.Encode(new AmqpAttach
            {
                Name = Encoding.UTF8.GetBytes(replyName),
                Handle = ReplyHandle,
                IsReceiver = true,
                SenderSettleMode = AmqpSenderSettleMode.Settled,
                Source = Frames.Source(address),
                Target = replyTo is null ? default : Frames.Target(replyTo),
                MaxMessageSize = maxReplySize,
            }));
            await Protocol.SendAsync(Frames.LinkFlow(ReplyHandle, credit: 1_000, incomingWindow: 100_000));
        }

        public static byte[] AttachRequestLink(string address, string name = "request") => Frames.Encode(new AmqpAttach
        {
            Name = Encoding.UTF8.GetBytes(name),
            Handle = RequestHandle,
            SenderSettleMode = AmqpSenderSettleMode.Settled,
            Source = Frames.Source("client"),
            Target = Frames.Target(address),
            InitialDeliveryCount = 0,
        });

        /// <summary>Returns the frame of a settled request with an empty delivery tag, as .NET sends it.</summary>
        public byte[] Request(
            string operation, byte[] body, string messageId = "a1 02 69 64", string? replyTo = "reply-to", string? linkName = null)
        {
            var output = new ArrayBufferWriter<byte>();
            var writer = new AmqpWriter(output);
            new AmqpMessageProperties
            {
                MessageId = Hex(messageId),
                ReplyTo = replyTo is null ? default(AmqpOptionalBytes) : Encoding.UTF8.GetBytes(replyTo).AsSpan(),
            }.WriteTo(ref writer);
            writer.WriteDescriptor(AmqpDescriptor.ApplicationProperties);
            var map = writer.BeginMap();
            writer.WriteString("operation");
            writer.WriteString(operation);
            if (linkName is not null)
            {
                writer.WriteString("associated-link-name");
                writer.WriteString(linkName);
            }

            writer.EndMap(map, linkName is null ? 1 : 2);
            writer.WriteDescriptor(AmqpDescriptor.AmqpValue);
            writer.WriteEncoded(body);
            writer.Flush();
            writer.Dispose();
            return Frames.Transfer(RequestHandle, _nextDeliveryId++, "", output.WrittenSpan, settled: true);
        }

        /// <summary>Sends a request and returns the encoded reply.</summary>
        public async Task<byte[]> SendAsync(
            string operation, byte[] body, string messageId = "a1 02 69 64", string? replyTo = "reply-to", string? linkName = null)
        {
            await Protocol.SendAsync(Request(operation, body, messageId, replyTo, linkName));
            return await ReadReplyAsync();
        }

        /// <summary>Reads one message, which can have several frames. Skips frames that are not transfers.</summary>
        public async Task<byte[]> ReadReplyAsync()
        {
            var message = new List<byte>();
            Transfer transfer;
            do
            {
                transfer = await Protocol.SkipToAsync<Transfer>();
                message.AddRange(transfer.Payload);
            }
            while (transfer.More);

            return [.. message];
        }

        /// <summary>Sends messages to the queue, each with one data section.</summary>
        public async Task EnqueueAsync(params byte[][] contents) =>
            await SendMessagesAsync("orders", [.. contents.Select(content => Frames.Message(content))]);

        /// <summary>Sends encoded messages to an entity on a link of their own, and returns the answers.</summary>
        public async Task<IReadOnlyList<Disposition>> SendMessagesAsync(string address, params byte[][] messages)
        {
            var answers = new List<Disposition>();
            await Protocol.SendAsync(Frames.Encode(new AmqpAttach
            {
                Name = "producer"u8,
                Handle = SendHandle,
                Source = Frames.Source("client"),
                Target = Frames.Target(address),
                InitialDeliveryCount = 0,
            }));
            await Protocol.SkipToAsync<Flow>();
            foreach (var message in messages)
            {
                await Protocol.SendAsync(TransferFrames(message));
                answers.Add(await Protocol.SkipToAsync<Disposition>());
            }

            await Protocol.SendAsync(Frames.Detach(SendHandle));
            await Protocol.SkipToAsync<Detach>();
            return answers;
        }

        /// <summary>Receives one message and returns its delivery tag, which has the lock token in .NET order. The link stays open.</summary>
        public async Task<(Guid LockToken, byte[] Message)> ReceiveAsync()
        {
            await Protocol.SendAsync(Frames.Encode(new AmqpAttach
            {
                Name = "consumer"u8,
                Handle = ReceiveHandle,
                IsReceiver = true,
                Source = Frames.Source("orders"),
                Target = Frames.Target("client"),
            }));
            await Protocol.SkipToAsync<Attach>();
            await Protocol.SendAsync(Frames.LinkFlow(ReceiveHandle, credit: 1, incomingWindow: 100_000));
            var transfer = await Protocol.SkipToAsync<Transfer>();
            _receivedDeliveryId = transfer.DeliveryId!.Value;
            return (new Guid(transfer.Tag!), transfer.Payload);
        }

        /// <summary>Gives the message of <see cref="ReceiveAsync"/> an encoded outcome, and waits for the answer.</summary>
        public async Task SettleAsync(byte[] outcome)
        {
            await Protocol.SendAsync(Frames.Disposition(_receivedDeliveryId, state: outcome));
            await Protocol.SkipToAsync<Disposition>();
        }

        /// <summary>Closes the connection and waits until the server has released it.</summary>
        public async Task CloseAsync()
        {
            await Protocol.SendAsync(Frames.Close());
            await Protocol.SkipToAsync<Close>();
            await connection.WaitForEndAsync();
        }

        /// <summary>Waits until the server has released the connection.</summary>
        public Task WaitForEndAsync() => connection.WaitForEndAsync();

        // The server accepts frames of up to 64 KB.
        private byte[] TransferFrames(byte[] message)
        {
            const int FrameSize = 60_000;
            var id = _nextDeliveryId++;
            var frames = new List<byte>();
            for (var start = 0; start < message.Length; start += FrameSize)
            {
                var part = message.AsSpan(start, Math.Min(FrameSize, message.Length - start));
                frames.AddRange(Frames.Transfer(SendHandle, id, "t", part, settled: false, more: start + FrameSize < message.Length));
            }

            return [.. frames];
        }
    }

    public static byte[] Hex(string text) => Convert.FromHexString(text.Replace(" ", "", StringComparison.Ordinal));
}

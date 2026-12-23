using System.Text;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.ExactFrames;

namespace Route127.Azure.Protocol.Tests;

/// <summary>
/// The real broker behind the real engine, with the queues <c>orders</c>, <c>other</c> and <c>sessions</c>, which requires sessions,
/// and the topic <c>events</c> with the subscriptions <c>first</c> and <c>second</c>.
/// </summary>
internal sealed class TransactionHarness
{
    private readonly Broker.Broker _broker;

    public TransactionHarness()
    {
        _broker = new Broker.Broker(
            new BrokerClocks(BrokerClock, new FakeTimeProvider()), new MessageRewriter(), new MessagePropertyReaderFactory(),
            FakeRuleCompiler.Returning(FakeRuleEvaluator.MatchAll()));
        _broker.Namespace.CreateQueue(new QueueDescription("orders") { LockDuration = TimeSpan.FromMinutes(1) });
        _broker.Namespace.CreateQueue(new QueueDescription("other") { LockDuration = TimeSpan.FromMinutes(1) });
        _broker.Namespace.CreateQueue(new QueueDescription("sessions") { RequiresSession = true });
        _broker.Namespace.CreateTopic(new TopicDescription("events"));
        foreach (var name in (string[])["first", "second"])
        {
            _broker.Namespace.CreateSubscription(new SubscriptionDescription("events", name), new RuleDescription("$Default", new TrueFilter()));
        }

        Server = new ProtocolServer(new ServiceBusLinkResolver(_broker, _broker.Memory, new FakeTimeProvider(), new RecordingLogger()));
    }

    public FakeTimeProvider BrokerClock { get; } = new(DateTimeOffset.UnixEpoch);

    public ProtocolServer Server { get; }

    public INamespaceManager Namespace => _broker.Namespace;

    /// <summary>The bytes that messages use, also those that wait for a commit.</summary>
    public long UsedBytes => _broker.Memory.UsedInBytes;

    /// <summary>Returns the texts of all messages of an entity, also of locked ones.</summary>
    public string[] Bodies(string path)
    {
        _broker.TryGetEntity(path, out var entity);
        var messages = new OutgoingDelivery[200];
        var count = entity!.Peek(0, null, messages).Value;
        return [.. messages.Take(count).Select(message => TransactionClient.ReadText(message.Message.Bytes.ToArray()))];
    }

    /// <summary>Opens a connection with a session on channel 0.</summary>
    public async Task<TransactionClient> ConnectAsync()
    {
        var connection = Server.Connect();
        await connection.Client.BeginAsync();
        return new TransactionClient(connection);
    }

    /// <summary>Opens a connection with a session that has a coordinator link with handle 0.</summary>
    public async Task<TransactionClient> ConnectWithCoordinatorAsync()
    {
        var client = await ConnectAsync();
        await client.OpenCoordinatorAsync();
        return client;
    }

    /// <summary>Sends messages without a transaction, on a connection of their own.</summary>
    public async Task SendAsync(string address, params string[] texts)
    {
        var client = await ConnectAsync();
        await client.OpenSenderAsync(1, address);
        foreach (var text in texts)
        {
            await client.Protocol.SendAsync(client.Message(1, text));
            await client.Protocol.SkipToAsync<Disposition>();
        }

        await client.Protocol.CloseAsync();
    }

    /// <summary>Waits for one message, takes it, and returns its text.</summary>
    public async Task<string> ReceiveAsync(string address)
    {
        var client = await ConnectAsync();
        await client.OpenReceiverAsync(1, address);
        var message = await client.ReceiveAsync();
        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: AmqpAccepted.Encoded.ToArray()));
        await client.Protocol.SkipToAsync<Disposition>();
        await client.Protocol.SendAsync(Frames.Close());
        await client.Protocol.SkipToAsync<Close>();
        return message.Text;
    }
}

internal sealed record ReceivedMessage(uint DeliveryId, Guid LockToken, string Text);

/// <summary>A client that sends the frames of transactional work. Ids of transactions are in hexadecimal.</summary>
internal sealed class TransactionClient(ServerConnection connection)
{
    public const string Declare = "00 53 77 00 53 31 45";
    public const string Accepted = "00 53 24 45";

    private const uint RequestHandle = 20;
    private const uint ReplyHandle = 21;

    // The delivery ids of the client count per AMQP session.
    private readonly Dictionary<ushort, uint> _deliveries = [];

    public ProtocolClient Protocol { get; } = connection.Client;

    public Task WaitForEndAsync() => connection.WaitForEndAsync();

    public async Task BeginSessionAsync(ushort channel)
    {
        await Protocol.SendAsync(Frames.Begin(channel));
        await Protocol.SkipToAsync<Begin>();
    }

    public async Task OpenCoordinatorAsync(uint handle = 0, ushort channel = 0)
    {
        await Protocol.SendAsync(AttachCoordinator(handle, channel));
        await Protocol.SkipToAsync<Attach>();
        await Protocol.SkipToAsync<Flow>();
    }

    public async Task OpenSenderAsync(uint handle, string address, ushort channel = 0)
    {
        await Protocol.SendAsync(Frames.AttachSender(handle, channel: channel, address: address));
        await Protocol.SkipToAsync<Attach>();
        await Protocol.SkipToAsync<Flow>();
    }

    public async Task OpenReceiverAsync(uint handle, string address, uint credit = 100, ushort channel = 0)
    {
        await Protocol.SendAsync(Frames.AttachReceiver(handle, channel: channel, address: address));
        await Protocol.SkipToAsync<Attach>();
        await Protocol.SendAsync(Frames.Encode(
            new AmqpFlow
            {
                NextIncomingId = 1, IncomingWindow = 5_000, OutgoingWindow = 5_000, Handle = handle, DeliveryCount = 0, LinkCredit = credit,
            },
            channel));
    }

    /// <summary>Asks for a receiver that the server refuses, and returns the condition.</summary>
    public async Task<string?> GetReceiverRefusalAsync(uint handle, string address, ushort channel = 0)
    {
        await Protocol.SendAsync(Frames.AttachReceiver(handle, channel: channel, address: address));
        await Protocol.SkipToAsync<Attach>();
        var condition = (await Protocol.SkipToAsync<Detach>()).Error?.Condition;
        await Protocol.SendAsync(Frames.Detach(handle, channel));
        return condition;
    }

    /// <summary>Starts a transaction and returns its id.</summary>
    public async Task<string> BeginAsync(uint handle = 0, ushort channel = 0)
    {
        await Protocol.SendAsync(Transfer(handle, Wire.Bytes(Declare), channel: channel));
        return Wire.Hex(ReadId((await Protocol.SkipToAsync<RawBody<DispositionCode>>()).Bytes));

        static byte[] ReadId(byte[] frame) => AmqpDeclared.Decode(AmqpDisposition.Decode(frame).State).TransactionId.ToArray();
    }

    /// <summary>The frame that ends a transaction.</summary>
    public byte[] Discharge(string id, bool fail, uint handle = 0, ushort channel = 0) =>
        Transfer(handle, Wire.Bytes($"00 53 77 00 53 32 c0 14 02 a0 10 {id} {(fail ? "41" : "42")}"), channel: channel);

    /// <summary>Ends a transaction, and returns the condition of the error, or null.</summary>
    public async Task<string?> EndAsync(string id, bool fail = false, uint handle = 0, ushort channel = 0)
    {
        await Protocol.SendAsync(Discharge(id, fail, handle, channel));
        return (await Protocol.SkipToAsync<Disposition>()).Error?.Condition;
    }

    /// <summary>The frame of a message with a text, in a transaction or without one.</summary>
    public byte[] Message(uint handle, string text, string? id = null, ushort channel = 0) =>
        Transfer(handle, Frames.Message(text), id, channel);

    /// <summary>Sends a message, and returns the condition of the error, or null.</summary>
    public async Task<string?> SendAsync(uint handle, string text, string? id = null, ushort channel = 0)
    {
        await Protocol.SendAsync(Message(handle, text, id, channel));
        return (await Protocol.SkipToAsync<Disposition>()).Error?.Condition;
    }

    public byte[] Transfer(
        uint handle, byte[] payload, string? id = null, ushort channel = 0, bool settled = false, uint? format = null)
    {
        var deliveryId = NextDeliveryId(channel);
        return Frames.Encode(
            new AmqpTransfer
            {
                Handle = handle,
                DeliveryId = deliveryId,
                DeliveryTag = BitConverter.GetBytes(deliveryId).AsSpan(),
                MessageFormat = format,
                Settled = settled,
                State = id is null ? default(ReadOnlySpan<byte>) : State(id),
            },
            channel,
            payload: payload);
    }

    public uint NextDeliveryId(ushort channel = 0)
    {
        var id = _deliveries.GetValueOrDefault(channel);
        _deliveries[channel] = id + 1;
        return id;
    }

    /// <summary>A transactional-state, with an outcome or without one.</summary>
    public static byte[] State(string id, string? outcome = null) => Wire.Bytes(InTransaction(id, outcome ?? "40"));

    public async Task<ReceivedMessage> ReceiveAsync()
    {
        var transfer = await Protocol.SkipToAsync<Transfer>();
        return new ReceivedMessage(transfer.DeliveryId!.Value, new Guid(transfer.Tag!), ReadText(transfer.Payload));
    }

    /// <summary>Opens the links for requests to an entity.</summary>
    public async Task OpenManagementAsync(string entity)
    {
        await OpenSenderAsync(RequestHandle, $"{entity}/$management");
        await Protocol.SendAsync(Frames.AttachReceiver(
            ReplyHandle, address: $"{entity}/$management", senderSettleMode: AmqpSenderSettleMode.Settled, target: Frames.Target("reply")));
        await Protocol.SkipToAsync<Attach>();
        await Protocol.SendAsync(Frames.LinkFlow(ReplyHandle, credit: 100));
    }

    /// <summary>The frame of a request, in a transaction or without one.</summary>
    public byte[] Request(string operation, string? id, params (string Key, string Value)[] body) => Transfer(
        RequestHandle,
        TestMessage.Join(
            TestMessage.Properties((0, "53 01"), (4, TestMessage.Text("reply"))),
            TestMessage.ApplicationProperties(("operation", TestMessage.Text(operation))),
            Wire.Bytes("00 53 77 " + ManagementFixture.Map(body))),
        id,
        settled: true);

    /// <summary>The request that settles a message by its lock token.</summary>
    public byte[] SettleRequest(Guid lockToken, string status, string? id = null) => Request(
        "com.microsoft:update-disposition", id,
        ("lock-tokens", ManagementFixture.Guids(lockToken)), ("disposition-status", TestMessage.Text(status)));

    /// <summary>Sends a request, and returns the encoded properties and the body of the reply.</summary>
    public async Task<(string Properties, string Body)> RequestAsync(
        string operation, string? id, params (string Key, string Value)[] body)
    {
        await Protocol.SendAsync(Request(operation, id, body));
        return await ReadReplyAsync();
    }

    /// <summary>Reads the next message, which must be the reply to a request.</summary>
    public async Task<(string Properties, string Body)> ReadReplyAsync()
    {
        var reply = (await Protocol.SkipToAsync<Transfer>()).Payload;
        var layout = SectionScanner.Scan(reply);
        return (TestMessage.Pairs(layout.ApplicationProperties.Slice(reply)), Wire.Hex(layout.Body.Slice(reply)));
    }

    /// <summary>Returns the text in the only data section of a message.</summary>
    public static string ReadText(byte[] message)
    {
        var body = SectionScanner.Scan(message).Body.Slice(message);

        // The descriptor, the type and a length of four bytes come first.
        return Encoding.UTF8.GetString(body[8..]);
    }
}

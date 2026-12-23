using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Testing;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Plays the engine and one connected client: opens links and passes messages to their endpoints.</summary>
internal sealed class TestClient(Func<AttachContext, LinkAttachResult> attach)
{
    /// <summary>The host name of the open frame.</summary>
    public string? HostName { get; init; }

    public ConnectionInfo Connection { get; init; } = new("connection-1", null, false, false);

    public static TestClient For(ILinkEndpointResolver resolver) => new(context =>
    {
        var result = resolver.AttachAsync(context, CancellationToken.None);
        return result.IsCompletedSuccessfully ? result.Result : throw new InvalidOperationException("The resolver waits.");
    });

    /// <summary>Opens the link on which the client sends its requests.</summary>
    public TestSender OpenSender(
        object session, string name = "sender", string address = "$cbs", SenderSettleMode mode = SenderSettleMode.Mixed)
    {
        var link = new FakeAmqpLink();
        var result = Attach(session, link, name, LinkDirection.Incoming, address, null, mode);
        return new TestSender(link, result.Incoming ?? throw new InvalidOperationException(result.Refusal?.Condition), result);
    }

    /// <summary>Opens the link on which the client receives responses, and gives it credit.</summary>
    public TestReceiver OpenReceiver(
        object session,
        string name = "receiver",
        string address = "$cbs",
        string? target = null,
        SenderSettleMode mode = SenderSettleMode.Mixed,
        uint credit = 100,
        ulong? maxMessageSize = null)
    {
        var link = new FakeAmqpLink();
        var result = Attach(session, link, name, LinkDirection.Outgoing, address, target, mode, maxMessageSize);
        var receiver = new TestReceiver(link, result.Outgoing ?? throw new InvalidOperationException(result.Refusal?.Condition));
        if (credit > 0)
        {
            receiver.Flow(credit);
        }

        return receiver;
    }

    public LinkAttachResult Attach(
        object session,
        IAmqpLink link,
        string name,
        LinkDirection direction,
        string? address,
        string? peerAddress = null,
        SenderSettleMode mode = SenderSettleMode.Mixed,
        ulong? maxMessageSize = null) => attach(new AttachContext
        {
            Connection = Connection,
            SessionKey = session,
            HostName = HostName,
            Link = link,
            Name = name,
            Direction = direction,
            Address = address,
            PeerAddress = peerAddress,
            SenderSettleMode = mode,
            MaxMessageSize = maxMessageSize,
        });
}

internal sealed record TestSender(FakeAmqpLink Link, IIncomingLink Endpoint, LinkAttachResult Result)
{
    private uint _lastId;

    public void Send(byte[] message, bool settled = false, string tag = "", string transactionId = "", uint format = 0) =>
        Endpoint.OnMessage(new IncomingDelivery
        {
            DeliveryId = ++_lastId,
            MessageFormat = format,
            Settled = settled,
            DeliveryTag = Wire.Bytes(tag),
            TransactionId = Wire.Bytes(transactionId),
            Payload = message,
        });

    /// <summary>Sends a message in chunks, as the engine passes on a large one.</summary>
    public void Send(ReceivedChunks chunks, bool settled = false, string transactionId = "", uint format = 0) =>
        Endpoint.OnMessage(new IncomingDelivery
        {
            DeliveryId = ++_lastId,
            MessageFormat = format,
            Settled = settled,
            TransactionId = Wire.Bytes(transactionId),
            Chunks = chunks,
        });

    /// <summary>The answers to the transfers, as "kind condition".</summary>
    public string[] Outcomes => [.. Link.Settlements.Select(item => $"{item.Outcome.Kind} {item.Outcome.Error?.Condition}".TrimEnd())];
}

internal sealed record TestReceiver(FakeAmqpLink Link, IOutgoingLink Endpoint)
{
    public TestResponse[] Responses => [.. Link.Transfers.Select(TestResponse.Decode)];

    public void Flow(uint credit, bool drain = false)
    {
        Link.Credit = credit;
        Endpoint.OnFlow(credit, drain);
    }
}

/// <summary>A response. The encoded values are in hexadecimal.</summary>
internal sealed record TestResponse(string? To, string CorrelationId, string Properties, string Body)
{
    public static TestResponse Decode(RecordedTransfer transfer)
    {
        byte[] message = [.. transfer.Prefix, .. transfer.Payload.Span];
        var layout = SectionScanner.Scan(message);
        var properties = AmqpMessageProperties.Decode(layout.Properties.Slice(message));
        return new TestResponse(
            PropertyValueCodec.ToText(properties.To),
            Wire.Hex(properties.CorrelationId),
            TestMessage.Pairs(layout.ApplicationProperties.Slice(message)),
            Wire.Hex(layout.Body.Slice(message)));
    }
}

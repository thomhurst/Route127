using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Protocol.Tests;

/// <summary>A resolver with the queue <c>orders</c> and its dead-letter subqueue, and one client.</summary>
internal sealed class EntityLinkFixture
{
    public EntityLinkFixture()
    {
        Queue = Broker.Add(new FakeMessageEntity("orders"));
        Broker.Namespace.CreateQueue(new QueueDescription("orders") { MaxMessageSizeInKilobytes = 256 });
        Broker.Add(new FakeMessageEntity("orders/$DeadLetterQueue", EntityKind.DeadLetterQueue));
        Resolver = new ServiceBusLinkResolver(Broker, new FakeTimeProvider(), Logger);
        Client = TestClient.For(Resolver);
    }

    public FakeBroker Broker { get; } = new();

    public FakeMessageEntity Queue { get; }

    public RecordingLogger Logger { get; } = new();

    public ServiceBusLinkResolver Resolver { get; }

    public TestClient Client { get; }

    public TestSender OpenSender(string address = "orders") => Client.OpenSender(new object(), address: address);

    public TestReceiver OpenReceiver(string address = "orders", SenderSettleMode mode = SenderSettleMode.Mixed, uint credit = 100) =>
        Client.OpenReceiver(new object(), address: address, mode: mode, credit: credit);

    /// <summary>Opens a link that the resolver should refuse, and returns the error.</summary>
    public AmqpErrorInfo? GetRefusal(
        LinkDirection direction, string? address, bool isCoordinator = false, string? filter = null) =>
        Resolver.AttachAsync(
            new AttachContext
            {
                Connection = Client.Connection,
                SessionKey = new object(),
                Link = new FakeAmqpLink(),
                Name = "link",
                Direction = direction,
                Address = address,
                IsCoordinator = isCoordinator,
                EncodedFilter = filter is null ? default : Map((filter, "40")),
            },
            CancellationToken.None).Result.Refusal;

    /// <summary>Encodes a map with symbols as keys. The values are in hexadecimal.</summary>
    public static byte[] Map(params (string Key, string Value)[] entries) =>
        Wire.Bytes(Wire.Write((ref AmqpWriter writer) => TestMessage.WriteMap(ref writer, entries, isSymbol: true)));
}

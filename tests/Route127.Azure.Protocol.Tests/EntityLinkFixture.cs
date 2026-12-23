using Microsoft.Extensions.Logging;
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
        Broker.Add(new FakeMessageEntity("orders/$DeadLetterQueue", EntityKind.DeadLetterQueue));
        Resolver = new ServiceBusLinkResolver(Broker, new MemoryBudget(long.MaxValue), Clock, Logger);
        Client = TestClient.For(Resolver);
    }

    public FakeBroker Broker { get; } = new();

    public HookedClock Clock { get; } = new(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero));

    public FakeMessageEntity Queue { get; }

    public RecordingLogger Logger { get; } = new();

    public ServiceBusLinkResolver Resolver { get; }

    public TestClient Client { get; }

    public TestSender OpenSender(string address = "orders", object? session = null) =>
        Client.OpenSender(session ?? new object(), address: address);

    /// <summary>Opens a link to the transaction coordinator.</summary>
    public void OpenCoordinator(object session)
    {
        var result = Resolver.AttachAsync(
            new AttachContext
            {
                Connection = Client.Connection,
                SessionKey = session,
                Link = new FakeAmqpLink(),
                Name = "coordinator",
                Direction = LinkDirection.Incoming,
                IsCoordinator = true,
            },
            CancellationToken.None).Result;
        if (result.Incoming is null)
        {
            throw new InvalidOperationException(result.Refusal?.Condition);
        }
    }

    /// <summary>Starts a transaction of <see cref="Client"/>.</summary>
    public IBrokerTransaction Begin() => Broker.Transactions.Begin(Client.Connection).Value!;

    public TestReceiver OpenReceiver(string address = "orders", SenderSettleMode mode = SenderSettleMode.Mixed, uint credit = 100, object? session = null) =>
        Client.OpenReceiver(session ?? new object(), address: address, mode: mode, credit: credit);

    /// <summary>Opens a link that the resolver should refuse, and returns the error.</summary>
    public AmqpErrorInfo? GetRefusal(
        LinkDirection direction, string? address, string? filter = null, string? hostName = null, object? session = null,
        (string Key, string Value)? property = null) =>
        Resolver.AttachAsync(
            new AttachContext
            {
                Connection = Client.Connection,
                SessionKey = session ?? new object(),
                HostName = hostName,
                Link = new FakeAmqpLink(),
                Name = "link",
                Direction = direction,
                Address = address,
                EncodedFilter = filter is null ? default : Map((filter, "40")),
                EncodedProperties = property is null ? default : Map(property.Value),
            },
            CancellationToken.None).Result.Refusal;

    /// <summary>Checks that the only entry of a level has the text of the error with its tracking id.</summary>
    public async Task AssertLoggedAsync(LogLevel level, AmqpErrorInfo? error)
    {
        await Assert.That(error?.Description).Contains(" TrackingId:");
        await Assert.That(Logger.GetTexts(level).Single()).Contains($"{error?.Condition}: {error?.Description}");
    }

    /// <summary>Encodes a map with symbols as keys. The values are in hexadecimal.</summary>
    public static byte[] Map(params (string Key, string Value)[] entries) =>
        Wire.Bytes(Wire.Write((ref AmqpWriter writer) => TestMessage.WriteMap(ref writer, entries, isSymbol: true)));
}

using System.Diagnostics.Metrics;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Management;
using Route127.Azure.Protocol.RequestResponse;
using Route127.Azure.Protocol.Transactions;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>A client with a request link and a reply link to the management node of an entity, normally the queue "orders".</summary>
internal sealed class ManagementFixture
{
    public const string Ok = "statusCode=71 00 00 00 c8;statusDescription=a1 02 4f 4b";
    public const string NothingFound = "statusCode=71 00 00 00 cc;statusDescription=a1 02 4f 4b";
    public const string EmptyMap = "00 53 77 c1 01 00";

    private readonly object _session = new();
    private TestReceiver _receiver;

    public ManagementFixture(params IManagementOperation[] furtherOperations)
        : this(new FakeBroker(), new FakeMessageEntity("orders"), furtherOperations)
    {
    }

    public ManagementFixture(FakeBroker broker, FakeMessageEntity entity, params IManagementOperation[] furtherOperations)
        : this(broker, entity.Path, furtherOperations)
    {
        Broker = broker;
        Entity = broker.Add(entity);
    }

    /// <summary>Uses any broker, so <see cref="Broker"/> and <see cref="Entity"/> are not those of the requests.</summary>
    public ManagementFixture(IBroker broker, string path, params IManagementOperation[] furtherOperations)
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero));
        var handler = new ManagementRequestHandler(
            broker, TransferGroups, clock, Logger, [.. ManagementOperations.CreateAll(broker.Namespace, SessionLinks), .. furtherOperations],
            new MessageMetrics(Meter));
        var node = new RequestResponseNode(handler, new RequestResponseOptions("statusCode", "statusDescription", 1 << 20), new WaitingResponses(Memory), clock, Logger);
        Client = new TestClient(context => node.Attach(context, path)) { HostName = "bus.example" };
        Sender = Client.OpenSender(_session);
        _receiver = Client.OpenReceiver(_session, credit: 100_000);
    }

    public FakeBroker Broker { get; } = new();

    public FakeMessageEntity Entity { get; } = new("unused");

    public RecordingLogger Logger { get; } = new();

    /// <summary>The budget of the node. A broker of the test has another one.</summary>
    public MemoryBudget Memory { get; } = new(long.MaxValue);

    /// <summary>Has the counters of the requests.</summary>
    public Meter Meter { get; } = new("test");

    /// <summary>The session links that requests can name. A test adds them.</summary>
    public FakeSessionLinks SessionLinks { get; } = new();

    /// <summary>The requests are in <see cref="Session"/>.</summary>
    public TransferGroups TransferGroups { get; } = new();

    public object Session => _session;

    public TestClient Client { get; }

    public TestSender Sender { get; }

    public TestResponse[] Responses => _receiver.Responses;

    /// <summary>How many deliveries the last reply counts as.</summary>
    public int LastMessageCount => _receiver.Link.Transfers[^1].MessageCount;

    /// <summary>The bytes of the last reply.</summary>
    public byte[] LastReply => [.. _receiver.Link.Transfers[^1].Prefix, .. _receiver.Link.Transfers[^1].Payload.Span];

    /// <summary>Opens a new link for the replies, on which the client accepts messages up to a size. The next requests use it.</summary>
    public void LimitReplies(int maxMessageSize) =>
        _receiver = Client.OpenReceiver(_session, credit: 100_000, maxMessageSize: (ulong)maxMessageSize);

    /// <summary>Sends a request with a map as its body, and returns the reply.</summary>
    public TestResponse Send(string operation, params (string Key, string Value)[] body) =>
        SendRaw([("operation", Text(operation))], Map(body));

    public TestResponse SendRaw((string Key, string Value)[] properties, string? body, string transactionId = "")
    {
        var count = _receiver.Link.Transfers.Count;
        Sender.Send(CreateRequest(properties, body), transactionId: transactionId);
        var responses = Responses;
        return responses.Length == count + 1 ? responses[^1] : throw new InvalidOperationException("There is not one reply.");
    }

    public static byte[] CreateRequest((string Key, string Value)[] properties, string? body) => Join(
        Properties((0, "53 01")),
        ApplicationProperties(properties),
        body is null ? [] : Wire.Bytes("00 53 77 " + body));

    /// <summary>Returns a map with string keys and encoded values.</summary>
    public static string Map(params (string Key, string Value)[] entries) =>
        Wire.Write((ref AmqpWriter writer) => WriteMap(ref writer, entries, isSymbol: false));

    public static string Guids(params Guid[] values) => Wire.Write((ref AmqpWriter writer) => writer.WriteGuidArray(values));

    /// <summary>Checks the status, the condition under both names, the text and the empty body of a failure.</summary>
    public static async Task AssertFailure(TestResponse response, int status, string condition, string text)
    {
        var values = ReadProperties(response);
        await Assert.That(values["statusCode"]).IsEqualTo($"71 {Wire.Hex([(byte)(status >> 24), (byte)(status >> 16), (byte)(status >> 8), (byte)status])}");
        var symbol = Wire.Write((ref AmqpWriter writer) => writer.WriteSymbol(condition));
        await Assert.That(values["errorCondition"]).IsEqualTo(symbol);
        await Assert.That(values["error-condition"]).IsEqualTo(symbol);
        await Assert.That(ReadText(values["statusDescription"])).Contains(text);
        await Assert.That(response.Body).IsEqualTo(EmptyMap);
    }

    /// <summary>
    /// Sends every truncated form of the requests, and each with random changes. Checks that each one is rejected or answered,
    /// and never with status 500.
    /// </summary>
    public static async Task AssertNeverThrows(ManagementFixture fixture, byte[][] requests, int seed)
    {
        var random = new Random(seed);

        var sent = 0;
        foreach (var request in requests)
        {
            for (var length = 0; length < request.Length; length++, sent++)
            {
                fixture.Sender.Send(request[..length]);
            }

            for (var i = 0; i < 5000; i++, sent++)
            {
                var changed = request.ToArray();
                for (var changes = random.Next(1, 4); changes > 0; changes--)
                {
                    changed[random.Next(changed.Length)] = (byte)random.Next(256);
                }

                fixture.Sender.Send(changed);
            }
        }

        // Each request is rejected or answered. An exception would give status 500 and an error in the log.
        await Assert.That(fixture.Sender.Outcomes.Length).IsEqualTo(sent);
        await Assert.That(fixture.Responses.Length).IsEqualTo(fixture.Sender.Outcomes.Count(outcome => outcome == "Accepted"));
        await Assert.That(fixture.Responses.Length).IsGreaterThan(1000);
        await Assert.That(fixture.Responses.Count(response => response.Properties.StartsWith("statusCode=71 00 00 01 f4", StringComparison.Ordinal)))
            .IsEqualTo(0);
        await Assert.That(fixture.Logger.GetTexts(LogLevel.Error)).IsEmpty();
    }

    public static Dictionary<string, string> ReadProperties(TestResponse response) =>
        response.Properties.Split(';').Select(pair => pair.Split('=')).ToDictionary(pair => pair[0], pair => pair[1]);

    private static string ReadText(string encoded) => new AmqpReader(Wire.Bytes(encoded)).ReadString();
}

/// <summary>Session links that exist only as a name and a lock.</summary>
internal sealed class FakeSessionLinks : ISessionLinkFinder
{
    private readonly Dictionary<(ConnectionInfo Connection, string EntityPath, string Name), ISessionLock> _links = [];

    public void Add(ConnectionInfo connection, string entityPath, string name, ISessionLock sessionLock) =>
        _links.Add((connection, entityPath, name), sessionLock);

    public ISessionLock? Find(ConnectionInfo connection, IMessageEntity entity, ReadOnlySpan<byte> linkName, string sessionId) =>
        _links.GetValueOrDefault((connection, entity.Path, Encoding.UTF8.GetString(linkName)));
}

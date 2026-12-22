using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Protocol.Management;
using Route127.Azure.Protocol.RequestResponse;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>A client with a request link and a reply link to the management node of the queue "orders".</summary>
internal sealed class ManagementFixture
{
    public const string Ok = "statusCode=71 00 00 00 c8;statusDescription=a1 02 4f 4b";
    public const string NothingFound = "statusCode=71 00 00 00 cc;statusDescription=a1 02 4f 4b";
    public const string EmptyMap = "00 53 77 c1 01 00";

    private readonly TestReceiver _receiver;

    public ManagementFixture(params IManagementOperation[] furtherOperations)
    {
        Entity = Broker.Add(new FakeMessageEntity("orders"));
        var clock = new FakeTimeProvider(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero));
        var handler = new ManagementRequestHandler(Broker, clock, Logger, [.. ManagementOperations.CreateAll(), .. furtherOperations]);
        var node = new RequestResponseNode(handler, new RequestResponseOptions("statusCode", "statusDescription", 1 << 20), Logger);
        Client = new TestClient(context => node.Attach(context, "orders"));
        var session = new object();
        Sender = Client.OpenSender(session);
        _receiver = Client.OpenReceiver(session, credit: 100_000);
    }

    public FakeBroker Broker { get; } = new();

    public FakeMessageEntity Entity { get; }

    public RecordingLogger Logger { get; } = new();

    public TestClient Client { get; }

    public TestSender Sender { get; }

    public TestResponse[] Responses => _receiver.Responses;

    /// <summary>The bytes of the last reply.</summary>
    public byte[] LastReply => [.. _receiver.Link.Transfers[^1].Prefix, .. _receiver.Link.Transfers[^1].Payload.Span];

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

    public static Dictionary<string, string> ReadProperties(TestResponse response) =>
        response.Properties.Split(';').Select(pair => pair.Split('=')).ToDictionary(pair => pair[0], pair => pair[1]);

    private static string ReadText(string encoded) => new AmqpReader(Wire.Bytes(encoded)).ReadString();
}

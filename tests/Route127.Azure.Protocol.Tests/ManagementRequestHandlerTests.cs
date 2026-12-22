using Microsoft.Extensions.Logging;
using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Management;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.ManagementFixture;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class ManagementRequestHandlerTests
{
    private const string Echo = "test:echo";

    private readonly EchoOperation _echo = new();
    private readonly ManagementFixture _fixture;

    public ManagementRequestHandlerTests() => _fixture = new ManagementFixture(_echo);

    [Test]
    public async Task Added_operation_gets_the_request_and_its_success_has_an_empty_map()
    {
        var response = _fixture.SendRaw(
            [("operation", Text(Echo)), ("associated-link-name", Text("link")), ("unknown", "41")], Map(("a", Text("b"))));

        await Assert.That(response).IsEqualTo(new TestResponse(null, "53 01", Ok, EmptyMap));
        await Assert.That(_echo.Requests.Single()).IsEqualTo("orders link  b");
        await Assert.That(_echo.Connection).IsSameReferenceAs(_fixture.Client.Connection);
        await Assert.That(_fixture.Logger.Entries).IsEmpty();
    }

    [Test]
    [Arguments("50 64", 100)]
    [Arguments("60 00 64", 100)]
    [Arguments("52 64", 100)]
    [Arguments("70 00 00 00 64", 100)]
    [Arguments("53 64", 100)]
    [Arguments("80 00 00 00 00 00 00 00 64", 100)]
    [Arguments("51 64", 100)]
    [Arguments("61 00 64", 100)]
    [Arguments("54 64", 100)]
    [Arguments("71 00 00 00 64", 100)]
    [Arguments("55 64", 100)]
    [Arguments("81 00 00 00 00 00 00 00 64", 100)]
    [Arguments("43", 0)]
    [Arguments("54 ff", 0)]
    [Arguments("80 ff ff ff ff ff ff ff ff", 4294967294)]
    [Arguments("40", null)]
    public async Task Timeout_can_have_each_integer_type(string encoded, long? milliseconds)
    {
        foreach (var name in (string[])["com.microsoft:server-timeout", "server-timeout"])
        {
            await Assert.That(_fixture.SendRaw([(name, encoded), ("operation", Text(Echo))], Map()).Properties).IsEqualTo(Ok);
            await Assert.That(_echo.Requests[^1]).IsEqualTo($"orders  {milliseconds} ");
        }
    }

    [Test]
    [Arguments("41")]
    [Arguments("a1 01 31")]
    [Arguments("82 40 59 00 00 00 00 00 00")]
    public async Task Timeout_of_another_type_is_refused(string encoded)
    {
        var response = _fixture.SendRaw([("server-timeout", encoded), ("operation", Text(Echo))], Map());

        await AssertFailure(response, 400, "com.microsoft:argument-error", "server-timeout");
    }

    [Test]
    public async Task Tracking_id_is_copied_to_a_success_and_a_failure()
    {
        foreach (var operation in (string[])[Echo, "unknown"])
        {
            var response = _fixture.SendRaw([("operation", Text(operation)), ("com.microsoft:tracking-id", Text("id"))], Map());

            await Assert.That(ReadProperties(response)["com.microsoft:tracking-id"]).IsEqualTo(Text("id"));
        }
    }

    [Test]
    [Arguments("a1 01 78", "The operation 'x' is not supported.")]
    [Arguments("a1 03 61 0a 62", "The operation 'ab' is not supported.")]
    [Arguments("a1 09 54 45 53 54 3a 45 43 48 4f", "The operation 'TEST:ECHO' is not supported.")]
    [Arguments("a1 00", "The request does not name an operation.")]
    [Arguments("54 01", "The request does not name an operation.")]
    [Arguments(null, "The request does not name an operation.")]
    public async Task Unknown_or_missing_operation_is_not_implemented_and_the_link_stays_usable(string? operation, string text)
    {
        var response = _fixture.SendRaw(operation is null ? [] : [("operation", operation)], Map());

        await AssertFailure(response, 501, "amqp:not-implemented", text);
        await Assert.That(_fixture.Logger.GetTexts(LogLevel.Warning).Single()).Contains("amqp:not-implemented");
        await Assert.That(_fixture.Send(Echo).Properties).IsEqualTo(Ok);
    }

    [Test]
    public async Task Very_long_operation_name_is_not_implemented() =>
        await AssertFailure(_fixture.Send(new string('é', 5000)), 501, "amqp:not-implemented", "is not supported");

    [Test]
    [Arguments(null)]
    [Arguments("40")]
    [Arguments("45")]
    [Arguments("a1 01 61")]
    [Arguments("00 53 01 c1 01 00")]
    public async Task Body_that_is_not_a_map_is_refused(string? body)
    {
        var response = _fixture.SendRaw([("operation", Text(Echo))], body);

        await AssertFailure(response, 400, "com.microsoft:argument-error", "The body of the request is not a map.");
        await Assert.That(_echo.Requests).IsEmpty();
    }

    [Test]
    public async Task Request_in_a_transaction_is_not_implemented()
    {
        var response = _fixture.SendRaw([("operation", Text(Echo))], Map(), transactionId: "01");

        await AssertFailure(response, 501, "amqp:not-implemented", "in a transaction");
        await Assert.That(_echo.Requests).IsEmpty();
    }

    [Test]
    public async Task Entity_is_looked_up_for_each_request()
    {
        await Assert.That(_fixture.Send(Echo).Properties).IsEqualTo(Ok);
        _fixture.Broker.Remove("orders");
        var response = _fixture.Send(Echo);

        await AssertFailure(response, 404, "amqp:not-found", "The messaging entity 'sb://localhost/orders' could not be found.");
    }

    [Test]
    public async Task Operation_can_wait()
    {
        var pending = new TaskCompletionSource<ManagementResult>();
        _echo.Answer = () => new(pending.Task);
        _fixture.Sender.Send(CreateRequest([("operation", Text(Echo)), ("com.microsoft:tracking-id", Text("id"))], Map()));
        await Assert.That(_fixture.Responses).IsEmpty();

        // Without RunContinuationsAsynchronously, the reply is sent before this returns.
        pending.SetResult(ManagementResult.NothingFound);

        await Assert.That(_fixture.Responses.Single().Properties)
            .IsEqualTo($"{NothingFound};com.microsoft:tracking-id={Text("id")}");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Defect_of_an_operation_gives_500_with_a_condition(bool isAsync)
    {
        _echo.Answer = () => isAsync
            ? ValueTask.FromException<ManagementResult>(new InvalidOperationException("broken"))
            : throw new InvalidOperationException("broken");

        await AssertFailure(_fixture.Send(Echo), 500, "amqp:internal-error", "internal error");
        await Assert.That(_fixture.Logger.GetTexts(LogLevel.Error).Single()).Contains("broken");
    }

    [Test]
    public async Task Truncated_and_random_requests_never_cause_an_exception()
    {
        _fixture.Entity.StoredMessages = [new OutgoingDelivery { Message = Decode(Wire.Bytes(Data)).Message, SequenceNumber = 1 }];
        byte[][] requests =
        [
            CreateRequest(
                [("operation", Text("com.microsoft:peek-message")), ("server-timeout", "70 00 00 00 64")],
                Map(("from-sequence-number", "55 01"), ("message-count", "54 05"), ("session-id", Text("s")), ("omit-message-body", "41"))),
            CreateRequest([("operation", Text("com.microsoft:renew-lock"))], Map(("lock-tokens", Guids(Guid.NewGuid(), Guid.NewGuid())))),
            CreateRequest(
                [("operation", Text("com.microsoft:update-disposition"))],
                Map(
                    ("lock-tokens", Guids(Guid.NewGuid())),
                    ("disposition-status", Text("suspended")),
                    ("deadletter-reason", Text("r")),
                    ("properties-to-modify", Map(("a", "54 01"), ("b", "74 22 50 00 01"))))),
        ];
        var random = new Random(106);

        var sent = 0;
        foreach (var request in requests)
        {
            for (var length = 0; length < request.Length; length++, sent++)
            {
                _fixture.Sender.Send(request[..length]);
            }

            for (var i = 0; i < 5000; i++, sent++)
            {
                var changed = request.ToArray();
                for (var changes = random.Next(1, 4); changes > 0; changes--)
                {
                    changed[random.Next(changed.Length)] = (byte)random.Next(256);
                }

                _fixture.Sender.Send(changed);
            }
        }

        // Each request is rejected or answered. An exception would give status 500 and an error in the log.
        await Assert.That(_fixture.Sender.Outcomes.Length).IsEqualTo(sent);
        await Assert.That(_fixture.Responses.Length).IsEqualTo(_fixture.Sender.Outcomes.Count(outcome => outcome == "Accepted"));
        await Assert.That(_fixture.Responses.Length).IsGreaterThan(1000);
        await Assert.That(_fixture.Responses.Count(response => response.Properties.StartsWith("statusCode=71 00 00 01 f4", StringComparison.Ordinal)))
            .IsEqualTo(0);
        await Assert.That(_fixture.Logger.GetTexts(LogLevel.Error)).IsEmpty();
    }

    /// <summary>The operation that #18 asks for as a proof: one class, and one line where it is registered.</summary>
    private sealed class EchoOperation : IManagementOperation
    {
        public Func<ValueTask<ManagementResult>>? Answer { get; set; }

        public List<string> Requests { get; } = [];

        public object? Connection { get; private set; }

        public string Name => Echo;

        public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct)
        {
            request.Body.TryReadText("a"u8, out var value, out _);
            var link = System.Text.Encoding.UTF8.GetString(request.AssociatedLinkName);
            Requests.Add($"{request.Entity.Path} {link} {request.Timeout?.TotalMilliseconds} {value}");
            Connection = request.Connection;
            return Answer?.Invoke() ?? default;
        }
    }
}

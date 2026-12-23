using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.ManagementFixture;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Tests the operation that deletes messages in batches.</summary>
public class BatchDeleteOperationTests
{
    private const string Delete = "com.microsoft:batch-delete-messages";
    private const string ArgumentError = "com.microsoft:argument-error";
    private const string OutOfRange = "com.microsoft:argument-out-of-range";
    private const string Time = "83 00 00 00 00 00 00 01 02";

    private readonly ManagementFixture _fixture = new();

    [Test]
    [Arguments(0, "54 00")]
    [Arguments(1, "54 01")]
    [Arguments(499, "71 00 00 01 f3")]
    public async Task Reply_has_the_number_of_deleted_messages_as_an_int(int deletable, string expected)
    {
        _fixture.Entity.DeletableMessages = deletable;

        var response = _fixture.Send(Delete, ("message-count", Int(500)), ("enqueued-time-utc", Time));

        await Assert.That(ReadProperties(response)["statusCode"]).IsEqualTo("71 00 00 00 c8");
        await AssertCount(response, expected);
        await Assert.That(_fixture.Entity.Deletions.Single())
            .IsEqualTo(new RecordedDeletion(500, DateTimeOffset.FromUnixTimeMilliseconds(0x0102), null));
    }

    [Test]
    [Arguments(1, null)]
    [Arguments(1, "s")]
    [Arguments(500, null)]
    [Arguments(500, "s")]
    [Arguments(500, "")]
    public async Task Count_and_session_are_passed_on(int count, string? sessionId)
    {
        (string, string)[] session = sessionId is null ? [] : [("session-id", Text(sessionId))];

        var response = _fixture.Send(Delete, [("message-count", Int(count)), ("enqueued-time-utc", Time), .. session]);

        await Assert.That(response.Properties).IsEqualTo(Ok);
        var call = _fixture.Entity.Deletions.Single();
        await Assert.That(call.MaxCount).IsEqualTo(count);
        await Assert.That(call.SessionId).IsEqualTo(sessionId);
    }

    [Test]
    [Arguments(-1, null)]
    [Arguments(0, null)]
    [Arguments(0, "s")]
    [Arguments(501, null)]
    [Arguments(501, "s")]
    public async Task Count_outside_the_limits_is_refused_without_a_call(int count, string? sessionId)
    {
        (string, string)[] session = sessionId is null ? [] : [("session-id", Text(sessionId))];

        var response = _fixture.Send(Delete, [("message-count", Int(count)), ("enqueued-time-utc", Time), .. session]);

        await AssertFailure(response, 400, OutOfRange, "Message count should be between 1 and 500");
        await Assert.That(_fixture.Entity.Deletions).IsEmpty();
    }

    [Test]
    public async Task Time_outside_the_range_of_dates_becomes_the_nearest_date()
    {
        foreach (var milliseconds in (long[])[long.MinValue, AmqpTimestamp.MaxValue, long.MaxValue])
        {
            var response = _fixture.Send(Delete, ("message-count", Int(1)), ("enqueued-time-utc", Timestamp(milliseconds)));
            await Assert.That(response.Properties).IsEqualTo(Ok);
        }

        await Assert.That(_fixture.Entity.Deletions.Select(call => call.EnqueuedBefore)
            .SequenceEqual([DateTimeOffset.MinValue, DateTimeOffset.MaxValue, DateTimeOffset.MaxValue])).IsTrue();
    }

    [Test]
    [Arguments("message-count", null, "The key 'message-count' is missing.")]
    [Arguments("message-count", "40", "The key 'message-count' is missing.")]
    [Arguments("message-count", "a1 01 31", "'message-count' is not an integer")]
    [Arguments("enqueued-time-utc", null, "The key 'enqueued-time-utc' is missing.")]
    [Arguments("enqueued-time-utc", "40", "The key 'enqueued-time-utc' is missing.")]
    [Arguments("enqueued-time-utc", "55 01", "'enqueued-time-utc' is not a timestamp")]
    [Arguments("session-id", "54 01", "'session-id' is not a string")]
    public async Task Missing_or_wrong_value_is_refused_without_a_call(string key, string? value, string error)
    {
        (string Key, string Value)[] valid = [("message-count", Int(1)), ("enqueued-time-utc", Time)];
        var body = valid.Where(entry => entry.Key != key).ToList();
        if (value is not null)
        {
            body.Add((key, value));
        }

        var response = _fixture.Send(Delete, [.. body]);

        await AssertFailure(response, 400, ArgumentError, error);
        await Assert.That(_fixture.Entity.Deletions).IsEmpty();
    }

    [Test]
    [Arguments(null)]
    [Arguments("s")]
    public async Task Error_of_the_broker_is_returned(string? sessionId)
    {
        _fixture.Entity.Error = new BrokerError(BrokerErrorCode.NotSupported, "Deleting messages is not supported yet.");
        (string, string)[] session = sessionId is null ? [] : [("session-id", Text(sessionId))];

        var response = _fixture.Send(Delete, [("message-count", Int(1)), ("enqueued-time-utc", Time), .. session]);

        await AssertFailure(response, 501, "amqp:not-implemented", "Deleting messages is not supported yet.");
    }

    [Test]
    public async Task Truncated_and_random_requests_never_cause_an_exception()
    {
        byte[][] requests =
        [
            CreateRequest([("operation", Text(Delete))], Map(("message-count", Int(5)), ("enqueued-time-utc", Time))),
            CreateRequest(
                [("operation", Text(Delete))],
                Map(("message-count", Int(500)), ("enqueued-time-utc", Timestamp(AmqpTimestamp.MaxValue)), ("session-id", Text("s")))),
        ];

        await AssertNeverThrows(_fixture, requests, seed: 145);
    }

    private static async Task AssertCount(TestResponse response, string expected) =>
        await Assert.That(response.Body).IsEqualTo("00 53 77 " + Map(("message-count", expected)));

    private static string Int(int value) => Wire.Write((ref AmqpWriter writer) => writer.WriteInt32(value));

    private static string Timestamp(long value) => Wire.Write((ref AmqpWriter writer) => writer.WriteTimestamp(value));
}

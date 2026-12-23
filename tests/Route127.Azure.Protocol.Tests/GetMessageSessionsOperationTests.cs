using System.Globalization;
using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Management;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.ManagementFixture;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Tests the operation that lists sessions.</summary>
public class GetMessageSessionsOperationTests
{
    private const string List = "com.microsoft:get-message-sessions";
    private const string ArgumentError = "com.microsoft:argument-error";
    private const string OutOfRange = "com.microsoft:argument-out-of-range";
    private const string Time = "83 00 00 00 00 00 00 01 02";
    private const int Limit = GetMessageSessionsOperation.MaxSessions;

    private readonly FakeSessionManager _sessions = new() { ListedSessions = ["a", "b", "c"] };
    private readonly ManagementFixture _fixture;

    public GetMessageSessionsOperationTests() =>
        _fixture = new ManagementFixture(new FakeBroker(), new FakeMessageEntity("orders", sessions: _sessions));

    [Test]
    public async Task Reply_has_an_array_of_strings_and_the_next_skip_as_an_int()
    {
        var response = Send(Timestamp(AmqpTimestamp.MaxValue), skip: 1, top: 100);

        // An array8 with two elements of type str32.
        await Assert.That(response).IsEqualTo(new TestResponse(
            null, "53 01", Ok, "00 53 77 " + Map(("sessions-ids", "e0 0c 02 b1 00 00 00 01 62 00 00 00 01 63"), ("skip", "54 03"))));
        await Assert.That(_sessions.Listings.Single()).IsEqualTo(new RecordedSessionListing(null, 1, 100));
    }

    [Test]
    [Arguments(253402300799998, false)]
    [Arguments(253402300799999, true)]
    [Arguments(253402300800000, true)]
    [Arguments(long.MaxValue, true)]
    [Arguments(0, false)]
    public async Task Last_millisecond_of_the_year_9999_and_later_ask_for_every_session(long milliseconds, bool isEverySession)
    {
        var response = Send(Timestamp(milliseconds));

        await Assert.That(response.Properties).IsEqualTo(Ok);
        await Assert.That(_sessions.Listings.Single().StateUpdatedAfter)
            .IsEqualTo(isEverySession ? null : DateTimeOffset.FromUnixTimeMilliseconds(milliseconds));
    }

    [Test]
    public async Task Time_before_the_range_of_dates_becomes_the_first_date()
    {
        var response = Send(Timestamp(long.MinValue));

        await Assert.That(response.Properties).IsEqualTo(Ok);
        await Assert.That(_sessions.Listings.Single().StateUpdatedAfter).IsEqualTo(DateTimeOffset.MinValue);
    }

    [Test]
    [Arguments(3)]
    [Arguments(int.MaxValue)]
    public async Task Nothing_to_list_gives_204_with_a_condition(int skip)
    {
        var response = Send(Time, skip);

        var condition = Wire.Write((ref AmqpWriter writer) => writer.WriteSymbol("com.microsoft:session-not-found"));
        await Assert.That(response).IsEqualTo(new TestResponse(
            null, "53 01", $"{NothingFound};errorCondition={condition};error-condition={condition}", EmptyMap));
    }

    [Test]
    public async Task Reply_without_sessions_keeps_the_tracking_id()
    {
        var response = _fixture.SendRaw(
            [("operation", Text(List)), ("com.microsoft:tracking-id", Text("t"))],
            Map(("last-updated-time", Time), ("skip", Int(3)), ("top", Int(1))));

        var properties = ReadProperties(response);
        await Assert.That(properties["statusCode"]).IsEqualTo("71 00 00 00 cc");
        await Assert.That(properties).ContainsKey("errorCondition");
        await Assert.That(properties["com.microsoft:tracking-id"]).IsEqualTo(Text("t"));
    }

    [Test]
    [Arguments("a1 01 7a")]
    [Arguments("a1 00")]
    [Arguments("40")]
    [Arguments("54 01")]
    public async Task Last_session_id_changes_nothing(string lastSessionId)
    {
        var expected = Send(Time, skip: 1);

        var response = _fixture.Send(
            List, ("last-updated-time", Time), ("skip", Int(1)), ("top", Int(100)), ("last-session-id", lastSessionId));

        await Assert.That(response).IsEqualTo(expected);
        await Assert.That(_sessions.Listings[1]).IsEqualTo(_sessions.Listings[0]);
    }

    [Test]
    public async Task Next_skip_continues_behind_the_last_session()
    {
        var first = Send(Time, skip: 0, top: 2);
        var second = Send(Time, skip: 2, top: 2);

        await Assert.That(first.Body).EndsWith(Text("skip") + " 54 02");
        await Assert.That(second.Body).EndsWith(Text("skip") + " 54 03");
    }

    [Test]
    public async Task Top_above_the_limit_is_accepted_when_all_sessions_fit()
    {
        _sessions.ListedSessions = CreateIds(Limit);

        var response = Send(Time, skip: 0, top: int.MaxValue);

        await Assert.That(response.Properties).IsEqualTo(Ok);
        await Assert.That(response.Body).EndsWith(Text("skip") + " " + Int(Limit));
    }

    [Test]
    public async Task Page_that_would_be_cut_is_refused_because_clients_take_a_short_page_for_the_last_one()
    {
        _sessions.ListedSessions = CreateIds(Limit + 1);

        await AssertFailure(Send(Time, skip: 0, top: Limit + 1), 400, OutOfRange, "at most 10000 sessions");

        await Assert.That(Send(Time, skip: 0, top: Limit).Body).EndsWith(Text("skip") + " " + Int(Limit));
        await Assert.That(Send(Time, skip: Limit, top: Limit).Body).EndsWith(Text("skip") + " " + Int(Limit + 1));
    }

    [Test]
    public async Task Entity_without_sessions_is_refused()
    {
        var response = new ManagementFixture().Send(List, ("last-updated-time", Time), ("skip", Int(0)), ("top", Int(1)));

        await AssertFailure(response, 400, "amqp:not-allowed", "does not require sessions");
    }

    [Test]
    [Arguments("last-updated-time", null, ArgumentError, "The key 'last-updated-time' is missing.")]
    [Arguments("last-updated-time", "40", ArgumentError, "The key 'last-updated-time' is missing.")]
    [Arguments("last-updated-time", "55 01", ArgumentError, "'last-updated-time' is not a timestamp")]
    [Arguments("skip", null, ArgumentError, "The key 'skip' is missing.")]
    [Arguments("skip", "a1 01 31", ArgumentError, "'skip' is not an integer")]
    [Arguments("skip", "54 ff", OutOfRange, "'skip' must not be negative")]
    [Arguments("top", null, ArgumentError, "The key 'top' is missing.")]
    [Arguments("top", "41", ArgumentError, "'top' is not an integer")]
    [Arguments("top", "54 00", OutOfRange, "'top' must be at least 1")]
    [Arguments("top", "54 ff", OutOfRange, "'top' must be at least 1")]
    public async Task Missing_or_wrong_value_is_refused_without_a_call(string key, string? value, string condition, string error)
    {
        (string Key, string Value)[] valid = [("last-updated-time", Time), ("skip", Int(0)), ("top", Int(1))];
        var body = valid.Where(entry => entry.Key != key).ToList();
        if (value is not null)
        {
            body.Add((key, value));
        }

        var response = _fixture.Send(List, [.. body]);

        await AssertFailure(response, 400, condition, error);
        await Assert.That(_sessions.Listings).IsEmpty();
    }

    [Test]
    public async Task Page_above_the_limit_of_the_link_is_refused_and_a_smaller_one_is_returned()
    {
        const int Limit = 1000;

        // Two bytes each in UTF-8.
        _sessions.ListedSessions = [.. Enumerable.Range(0, 10).Select(i => $"{i}{new string('é', 50)}")];
        _fixture.LimitReplies(Limit);

        await AssertFailure(Send(Time), 403, "amqp:link:message-size-exceeded", $"at most {Limit} bytes");
        await Assert.That(Send(Time, top: 7).Properties).IsEqualTo(Ok);
        await Assert.That(_fixture.LastReply.Length).IsLessThanOrEqualTo(Limit);
    }

    [Test]
    public async Task Error_of_the_broker_is_returned()
    {
        _sessions.ListError = new BrokerError(BrokerErrorCode.EntityDisabled);

        await AssertFailure(Send(Time), 400, "com.microsoft:entity-disabled", "disabled");
    }

    [Test]
    public async Task Truncated_and_random_requests_never_cause_an_exception()
    {
        byte[][] requests =
        [
            CreateRequest([("operation", Text(List))], Map(("last-updated-time", Time), ("skip", Int(0)), ("top", Int(1)))),
            CreateRequest(
                [("operation", Text(List))],
                Map(
                    ("last-updated-time", Timestamp(AmqpTimestamp.MaxValue)),
                    ("skip", Int(1)),
                    ("top", Int(100)),
                    ("last-session-id", Text("a")))),
        ];

        await AssertNeverThrows(_fixture, requests, seed: 145);
    }

    private TestResponse Send(string time, int skip = 0, int top = 100) =>
        _fixture.Send(List, ("last-updated-time", time), ("skip", Int(skip)), ("top", Int(top)));

    private static string[] CreateIds(int count) =>
        [.. Enumerable.Range(0, count).Select(i => i.ToString("D5", CultureInfo.InvariantCulture))];

    private static string Int(int value) => Wire.Write((ref AmqpWriter writer) => writer.WriteInt32(value));

    private static string Timestamp(long value) => Wire.Write((ref AmqpWriter writer) => writer.WriteTimestamp(value));
}

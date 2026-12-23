using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.ManagementFixture;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Tests the operations for peek, lock renewal and settlement.</summary>
public class ManagementOperationTests
{
    private const string Peek = "com.microsoft:peek-message";
    private const string Renew = "com.microsoft:renew-lock";
    private const string Settle = "com.microsoft:update-disposition";
    private const string ArgumentError = "com.microsoft:argument-error";

    // The bytes differ between the orders of RFC 4122 and .NET.
    private static readonly Guid Token = new("00112233-4455-6677-8899-aabbccddeeff");
    private static readonly Guid Token2 = new("10112233-4455-6677-8899-aabbccddeeff");
    private static readonly Guid Token3 = new("20112233-4455-6677-8899-aabbccddeeff");

    // An array with one uuid in the order of RFC 4122.
    private const string EncodedToken = "e0 12 01 98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff";

    private readonly ManagementFixture _fixture = new();

    [Test]
    public async Task Renewal_reads_uuid_in_network_order_and_returns_an_array_of_timestamps()
    {
        _fixture.Entity.LockedUntil = DateTimeOffset.FromUnixTimeMilliseconds(0x0102);

        var response = _fixture.Send(Renew, ("lock-tokens", EncodedToken));

        await Assert.That(_fixture.Entity.Renewals).IsEquivalentTo([Token]);
        await Assert.That(response.Properties).IsEqualTo(Ok);
        await Assert.That(response.Body).IsEqualTo(
            "00 53 77 " + Map(("expirations", "e0 0a 01 83 00 00 00 00 00 00 01 02")));
    }

    [Test]
    public async Task Renewal_stops_at_the_first_lost_lock()
    {
        _fixture.Entity.LostLocks = [Token2];

        var response = _fixture.Send(Renew, ("lock-tokens", Guids(Token, Token2, Token3)));

        await AssertFailure(response, 410, "com.microsoft:message-lock-lost", "The lock supplied is invalid.");
        await Assert.That(_fixture.Entity.Renewals).IsEquivalentTo([Token]);
    }

    public static IEnumerable<(string Operation, string Key, string? Value, string Error)> InvalidValues()
    {
        foreach (var operation in (string[])[Renew, Settle])
        {
            yield return (operation, "lock-tokens", null, "The key 'lock-tokens' is missing.");
            yield return (operation, "lock-tokens", "40", "The key 'lock-tokens' is missing.");
            yield return (operation, "lock-tokens", "98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff", "'lock-tokens' is not an array of uuid");
            yield return (operation, "lock-tokens", "45", "'lock-tokens' is not an array of uuid");
            yield return (operation, "lock-tokens", "e0 03 01 54 01", "'lock-tokens' is not an array of uuid");
            yield return (operation, "lock-tokens", "e0 02 00 98", "'lock-tokens' is empty");
            yield return (operation, "lock-tokens", "e0 01 00", "'lock-tokens' is empty");
        }

        yield return (Peek, "from-sequence-number", null, "The key 'from-sequence-number' is missing.");
        yield return (Peek, "from-sequence-number", Text("1"), "'from-sequence-number' is not an integer");
        yield return (Peek, "message-count", null, "The key 'message-count' is missing.");
        yield return (Peek, "message-count", "82 40 59 00 00 00 00 00 00", "'message-count' is not an integer");
        yield return (Peek, "session-id", "54 01", "'session-id' is not a string");
        yield return (Peek, "omit-message-body", "54 01", "'omit-message-body' is not a boolean");
        yield return (Settle, "disposition-status", null, "The key 'disposition-status' is missing.");
        yield return (Settle, "disposition-status", "54 01", "'disposition-status' is not a string");
        yield return (Settle, "disposition-status", Text("Completed"), "The value 'Completed' of 'disposition-status' is not supported.");
        yield return (Settle, "disposition-status", Text("deferred"), "The value 'deferred' of 'disposition-status' is not supported.");
        yield return (Settle, "deadletter-reason", "54 01", "'deadletter-reason' is not a string");
        yield return (Settle, "deadletter-description", "54 01", "'deadletter-description' is not a string");
        yield return (Settle, "session-id", "54 01", "'session-id' is not a string");
        yield return (Settle, "properties-to-modify", "45", "'properties-to-modify' is invalid. The value is not a map.");
        yield return (Settle, "properties-to-modify", "c1 05 02 54 01 54 01", "The name of a property is not a string.");
        yield return (
            Settle,
            "properties-to-modify",
            Map([.. Enumerable.Range(0, 1001).Select(i => ($"p{i}", "41"))]),
            "The map has more than 1000 properties.");
    }

    [Test]
    [MethodDataSource(nameof(InvalidValues))]
    public async Task Missing_or_wrong_value_is_refused_without_a_call(string operation, string key, string? value, string error)
    {
        (string Key, string Value)[] valid = operation switch
        {
            Peek => [("from-sequence-number", "55 01"), ("message-count", "54 01")],
            Renew => [("lock-tokens", EncodedToken)],
            _ => [("lock-tokens", EncodedToken), ("disposition-status", Text("suspended"))],
        };
        var body = valid.Where(entry => entry.Key != key).ToList();
        if (value is not null)
        {
            body.Add((key, value));
        }

        var response = _fixture.Send(operation, [.. body]);

        await AssertFailure(response, 400, ArgumentError, error);
        await Assert.That(_fixture.Entity.Peeks.Count + _fixture.Entity.Renewals.Count + _fixture.Entity.Settlements.Count).IsEqualTo(0);
    }

    [Test]
    [Arguments("completed", SettlementKind.Complete)]
    [Arguments("abandoned", SettlementKind.Abandon)]
    [Arguments("suspended", SettlementKind.DeadLetter)]
    [Arguments("defered", SettlementKind.Defer)]
    public async Task Each_status_settles_in_its_own_way(string status, SettlementKind kind)
    {
        var response = _fixture.Send(
            Settle, ("lock-tokens", EncodedToken), ("disposition-status", Text(status)), ("session-id", Text("s")), ("deadletter-reason", "40"));

        await Assert.That(response).IsEqualTo(new TestResponse(null, "53 01", Ok, EmptyMap));
        await Assert.That(_fixture.Entity.Settlements.Single())
            .IsEqualTo(new RecordedMessageSettlement(Token, new Settlement(kind) { SessionId = "s" }, null));
    }

    [Test]
    public async Task Own_keys_of_a_dead_letter_reason_win_over_the_changed_properties()
    {
        _fixture.Send(
            Settle,
            ("lock-tokens", EncodedToken),
            ("disposition-status", Text("suspended")),
            ("deadletter-reason", Text("key")),
            ("properties-to-modify", Map(
                ("deadletterreason", Text("property")), ("DeadLetterErrorDescription", Text("kept")), ("color", Text("red")))));

        var settlement = _fixture.Entity.Settlements.Single().Settlement;
        await Assert.That(settlement.DeadLetterReason).IsEqualTo("key");
        await Assert.That(settlement.DeadLetterDescription).IsNull();
        await Assert.That(settlement.PropertiesToModify!.Select(change => $"{change.Name}={change.Value.Reference}"))
            .IsEquivalentTo(["DeadLetterErrorDescription=kept", "color=red"]);
    }

    [Test]
    [Arguments("40")]
    [Arguments("41")]
    [Arguments("54 05")]
    [Arguments("71 00 01 00 00")]
    [Arguments("55 05")]
    [Arguments("50 05")]
    [Arguments("61 00 05")]
    [Arguments("52 05")]
    [Arguments("80 ff ff ff ff ff ff ff ff")]
    [Arguments("72 3f 80 00 00")]
    [Arguments("82 3f f0 00 00 00 00 00 00")]
    [Arguments("74 22 50 00 01")]
    [Arguments("73 00 00 00 41")]
    [Arguments("83 00 00 00 00 00 00 01 02")]
    [Arguments("83 7f ff ff ff ff ff ff ff")]
    [Arguments("98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff")]
    [Arguments("a0 02 01 02")]
    [Arguments("a1 01 61")]
    [Arguments("a3 01 61")]
    [Arguments("00 a3 16 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 74 69 6d 65 73 70 61 6e 55 05")]
    [Arguments("00 a3 1d 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 64 61 74 65 74 69 6d 65 2d 6f 66 66 73 65 74 55 05")]
    [Arguments("c0 03 01 54 05")]
    public async Task Changed_property_reaches_the_message_with_its_type(string value)
    {
        _fixture.Send(
            Settle, ("lock-tokens", EncodedToken), ("disposition-status", Text("abandoned")), ("properties-to-modify", Map(("p", value))));

        var changes = _fixture.Entity.Settlements.Single().Settlement.PropertiesToModify!;
        var message = Rewrite(Decode(ApplicationProperties(("p", "41")), Wire.Bytes(Data)).Message, changes);
        var section = message.GetSection(message.Sections.ApplicationProperties).ToArray();

        // Compared as objects, because the same value of the same type can be encoded with another width.
        await Assert.That(Describe(Pairs(section)["p=".Length..])).IsEqualTo(Describe(value));

        static string Describe(string encoded)
        {
            var reader = new AmqpReader(Wire.Bytes(encoded));
            var type = reader.PeekType();
            if (type is AmqpType.Described or AmqpType.List or AmqpType.Timestamp)
            {
                return $"{type} {encoded.Replace("81 00 00 00 00 00 00 00", "55", StringComparison.Ordinal)}";
            }

            return $"{type} {Wire.ReadObject(ref reader)}";
        }
    }

    [Test]
    public async Task Settlement_stops_at_the_first_lost_lock()
    {
        _fixture.Entity.LostLocks = [Token2];

        var response = _fixture.Send(
            Settle, ("lock-tokens", Guids(Token, Token2, Token3)), ("disposition-status", Text("completed")));

        await AssertFailure(response, 410, "com.microsoft:message-lock-lost", "The lock supplied is invalid.");
        await Assert.That(_fixture.Entity.Settlements.Select(settlement => settlement.LockToken)).IsEquivalentTo([Token]);
    }

    [Test]
    public async Task Peek_returns_a_list_of_maps_with_complete_messages()
    {
        var properties = ApplicationProperties(("a", "41"));
        _fixture.Entity.StoredMessages =
        [
            CreateDelivery(7, properties, Wire.Bytes(Data), Wire.Bytes(Footer)) with { DeliveryCount = 3, State = MessageState.Scheduled },
        ];

        var response = _fixture.Send(Peek, ("from-sequence-number", "55 05"), ("message-count", "54 0a"), ("session-id", Text("s")));

        await Assert.That(_fixture.Entity.Peeks.Single()).IsEqualTo(new RecordedPeek(5, "s", 10));
        await Assert.That(response.Properties).IsEqualTo(Ok);
        var message = ReadMessages(_fixture.LastReply).Single();
        var layout = SectionScanner.Scan(message);
        var header = AmqpMessageHeader.Decode(layout.Header.Slice(message)).DeliveryCount;
        var annotations = Pairs(layout.MessageAnnotations.Slice(message));
        await Assert.That(header).IsEqualTo(3u);
        await Assert.That(annotations).IsEqualTo(
            "x-opt-sequence-number=55 07;x-opt-enqueue-sequence-number=55 07;x-opt-enqueued-time=83 00 00 00 00 00 00 01 02;"
            + "x-opt-message-state=54 02");
        await Assert.That(Wire.Hex(message)).EndsWith(Wire.Hex(Join(properties, Wire.Bytes(Data), Wire.Bytes(Footer))));
    }

    [Test]
    public async Task Peek_can_leave_out_the_body()
    {
        var properties = ApplicationProperties(("a", "41"));
        _fixture.Entity.StoredMessages = [CreateDelivery(1, properties, Wire.Bytes(Data), Wire.Bytes(Footer))];

        _fixture.Send(Peek, ("from-sequence-number", "55 01"), ("message-count", "54 01"), ("omit-message-body", "41"));

        await Assert.That(Wire.Hex(ReadMessages(_fixture.LastReply).Single())).EndsWith(Wire.Hex(Join(properties, Wire.Bytes(Footer))));
    }

    [Test]
    public async Task Peek_that_finds_nothing_gives_204_with_an_empty_map()
    {
        var response = _fixture.Send(Peek, ("from-sequence-number", "55 01"), ("message-count", "54 01"));

        await Assert.That(response).IsEqualTo(new TestResponse(null, "53 01", NothingFound, EmptyMap));
    }

    [Test]
    [Arguments("50 07", "52 07", 7L, 7)]
    [Arguments("60 00 07", "70 00 00 00 07", 7L, 7)]
    [Arguments("53 07", "80 00 00 00 00 00 00 00 07", 7L, 7)]
    [Arguments("51 07", "61 00 07", 7L, 7)]
    [Arguments("71 00 00 00 07", "55 07", 7L, 7)]
    [Arguments("55 ff", "54 fa", null, 0)]
    [Arguments("55 ff", "71 00 00 00 fa", -1L, 250)]
    [Arguments("44", "71 00 00 00 fb", 0L, 250)]
    [Arguments("80 ff ff ff ff ff ff ff ff", "80 ff ff ff ff ff ff ff ff", long.MaxValue, 250)]
    public async Task Peek_accepts_every_integer_type_and_limits_the_count(string from, string count, long? expectedFrom, int expectedCount)
    {
        var response = _fixture.Send(Peek, ("from-sequence-number", from), ("message-count", count));

        if (expectedFrom is null)
        {
            await AssertFailure(response, 400, "com.microsoft:argument-out-of-range", "'message-count' must be at least 1");
            return;
        }

        await Assert.That(_fixture.Entity.Peeks.Single()).IsEqualTo(new RecordedPeek(expectedFrom.Value, null, expectedCount));
    }

    [Test]
    public async Task Peek_returns_at_most_250_messages()
    {
        _fixture.Entity.StoredMessages = [.. Enumerable.Range(1, 251).Select(number => CreateDelivery(number, Wire.Bytes(Data)))];

        _fixture.Send(Peek, ("from-sequence-number", "44"), ("message-count", "71 00 00 00 fb"));

        await Assert.That(ReadMessages(_fixture.LastReply).Select(ReadNumber)).IsEquivalentTo(Enumerable.Range(1, 250).Select(i => (long)i));
    }

    [Test]
    [Arguments(1)]
    [Arguments(1000)]
    [Arguments(10_000)]
    [Arguments(300_000)]
    [Arguments(2_000_000)]
    public async Task Peek_stops_at_the_size_limit_and_continues_behind_the_last_message(int bodySize)
    {
        const int Limit = 1024 * 1024;
        var total = bodySize == 1 ? 250 : Math.Min(250, (3 * Limit / bodySize) + 3);
        _fixture.Entity.StoredMessages = [.. Enumerable.Range(1, total).Select(number => CreateDelivery(number, CreateBody(bodySize)))];

        var numbers = new List<long>();
        while (numbers.Count < total)
        {
            _fixture.Send(Peek, ("from-sequence-number", Number(numbers.Count + 1)), ("message-count", "71 00 00 00 fa"));
            var found = ReadMessages(_fixture.LastReply);
            numbers.AddRange(found.Select(ReadNumber));

            await Assert.That(found.Count).IsGreaterThan(0);
            await Assert.That(_fixture.LastReply.Length <= Limit || found.Count == 1).IsTrue();

            // The limit is used: another message would not have fitted, unless there was none.
            await Assert.That(numbers.Count == total || _fixture.LastReply.Length + bodySize + 200 > Limit).IsTrue();
        }

        await Assert.That(numbers.SequenceEqual(Enumerable.Range(1, total).Select(number => (long)number))).IsTrue();
    }

    [Test]
    [Arguments(1000)]
    [Arguments(5000)]
    [Arguments(100_000)]
    public async Task Peek_stops_at_a_lower_limit_of_the_link_and_continues(int limit)
    {
        const int Total = 30;
        const int BodySize = 300;
        _fixture.Entity.StoredMessages = [.. Enumerable.Range(1, Total).Select(number => CreateDelivery(number, CreateBody(BodySize)))];
        _fixture.LimitReplies(limit);

        var numbers = new List<long>();
        while (numbers.Count < Total)
        {
            _fixture.Send(Peek, ("from-sequence-number", Number(numbers.Count + 1)), ("message-count", "71 00 00 00 fa"));
            var found = ReadMessages(_fixture.LastReply);
            numbers.AddRange(found.Select(ReadNumber));

            await Assert.That(found.Count).IsGreaterThan(0);
            await Assert.That(_fixture.LastReply.Length).IsLessThanOrEqualTo(limit);

            // The limit is used: another message would not have fitted, unless there was none.
            await Assert.That(numbers.Count == Total || _fixture.LastReply.Length + BodySize + 200 > limit).IsTrue();
        }

        await Assert.That(numbers.SequenceEqual(Enumerable.Range(1, Total).Select(number => (long)number))).IsTrue();
    }

    [Test]
    [Arguments(1)]
    [Arguments(1000)]
    public async Task Peek_returns_a_single_message_above_the_limit_of_the_link(int limit)
    {
        _fixture.Entity.StoredMessages = [CreateDelivery(1, CreateBody(2000)), CreateDelivery(2, CreateBody(1))];
        _fixture.LimitReplies(limit);

        _fixture.Send(Peek, ("from-sequence-number", "55 01"), ("message-count", "54 02"));

        await Assert.That(ReadMessages(_fixture.LastReply).Select(ReadNumber)).IsEquivalentTo([1L]);
    }

    [Test]
    public async Task Peek_stops_at_1_MiB_when_the_limit_of_the_link_is_higher()
    {
        _fixture.Entity.StoredMessages = [.. Enumerable.Range(1, 5).Select(number => CreateDelivery(number, CreateBody(300_000)))];
        _fixture.LimitReplies(int.MaxValue);

        _fixture.Send(Peek, ("from-sequence-number", "55 01"), ("message-count", "54 05"));

        await Assert.That(ReadMessages(_fixture.LastReply).Count).IsEqualTo(3);
    }

    [Test]
    public async Task Peek_copes_with_a_message_whose_annotations_are_large()
    {
        var annotations = Annotations(("x-custom", Text(new string('a', 5000))));
        _fixture.Entity.StoredMessages = [CreateDelivery(1, annotations, Wire.Bytes(Data)), CreateDelivery(2, Wire.Bytes(Data))];

        _fixture.Send(Peek, ("from-sequence-number", "55 01"), ("message-count", "54 02"));

        var messages = ReadMessages(_fixture.LastReply);
        await Assert.That(messages.Select(ReadNumber)).IsEquivalentTo([1L, 2L]);
        await Assert.That(messages[0].Length).IsGreaterThan(5000);
    }

    [Test]
    [Arguments(Peek)]
    [Arguments(Renew)]
    [Arguments(Settle)]
    public async Task Error_of_the_broker_is_returned(string operation)
    {
        _fixture.Entity.Error = new BrokerError(BrokerErrorCode.EntityDisabled);

        var response = _fixture.Send(
            operation,
            ("lock-tokens", EncodedToken),
            ("disposition-status", Text("completed")),
            ("from-sequence-number", "55 01"),
            ("message-count", "54 01"));

        await AssertFailure(response, 400, "com.microsoft:entity-disabled", "The messaging entity 'orders' is currently disabled.");
    }

    /// <summary>Reads the reply of a peek. Fails when a value does not have its exact type.</summary>
    private static List<byte[]> ReadMessages(byte[] reply)
    {
        var body = new AmqpReader(SectionScanner.Scan(reply).Body.Slice(reply));
        body.ReadDescriptor();
        var map = body.ReadMap(out var pairs);
        if (pairs != 1 || map.PeekType() != AmqpType.String || map.ReadString() != "messages")
        {
            throw new InvalidOperationException("The body has other keys.");
        }

        var result = new List<byte[]>();
        var list = map.ReadList(out _);
        while (!list.AtEnd)
        {
            var entry = list.ReadMap(out pairs);
            if (pairs != 1 || entry.PeekType() != AmqpType.String || entry.ReadString() != "message")
            {
                throw new InvalidOperationException("The entry has other keys.");
            }

            result.Add(entry.ReadBinary().ToArray());
        }

        return result;
    }

    private static long ReadNumber(byte[] message)
    {
        AmqpMapReader.TryFind(SectionScanner.Scan(message).MessageAnnotations.Slice(message), "x-opt-sequence-number"u8, out var number);
        return new AmqpReader(number).ReadInt64();
    }
}

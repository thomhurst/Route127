using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Management;
using Route127.Testing;
using static Route127.Azure.Protocol.Tests.ManagementFixture;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Tests the operations that receive deferred messages and cancel scheduled ones.</summary>
public class SequenceNumberOperationTests
{
    private const string Receive = "com.microsoft:receive-by-sequence-number";
    private const string Cancel = "com.microsoft:cancel-scheduled-message";
    private const string ArgumentError = "com.microsoft:argument-error";
    private const string OutOfRange = "com.microsoft:argument-out-of-range";
    private const string PeekLockMode = "52 01";
    private const int MaxNumbers = 10_000;

    // The bytes differ between the orders of RFC 4122 and .NET.
    private static readonly Guid Token = new("00112233-4455-6677-8899-aabbccddeeff");

    private readonly ManagementFixture _fixture = new();

    [Test]
    [Arguments("e0 0a 01 81 00 00 00 00 00 00 01 02", new[] { 0x0102L })]
    [Arguments("e0 05 03 55 07 ff 05", new[] { 7L, -1L, 5L })]
    [Arguments("f0 00 00 00 0d 00 00 00 01 81 7f ff ff ff ff ff ff ff", new[] { long.MaxValue })]
    public async Task Cancel_passes_the_numbers_on_and_replies_with_an_empty_map(string encoded, long[] expected)
    {
        var response = _fixture.Send(Cancel, ("sequence-numbers", encoded));

        await Assert.That(response).IsEqualTo(new TestResponse(null, "53 01", Ok, EmptyMap));
        var call = _fixture.Entity.Cancellations.Single();
        await Assert.That(call.SequenceNumbers.SequenceEqual(expected)).IsTrue();
        await Assert.That(call.Transaction).IsNull();
    }

    [Test]
    [Arguments("50 00", ReceiveMode.ReceiveAndDelete)]
    [Arguments("50 01", ReceiveMode.PeekLock)]
    [Arguments("43", ReceiveMode.ReceiveAndDelete)]
    [Arguments("52 01", ReceiveMode.PeekLock)]
    [Arguments("70 00 00 00 01", ReceiveMode.PeekLock)]
    [Arguments("60 00 01", ReceiveMode.PeekLock)]
    [Arguments("54 01", ReceiveMode.PeekLock)]
    [Arguments("55 00", ReceiveMode.ReceiveAndDelete)]
    public async Task Receive_accepts_every_integer_type_for_the_mode(string encoded, ReceiveMode mode)
    {
        _fixture.Entity.StoredMessages = [CreateDelivery(7, Wire.Bytes(Data))];

        var response = _fixture.Send(
            Receive, ("sequence-numbers", Numbers(7)), ("receiver-settle-mode", encoded), ("session-id", Text("s")));

        await Assert.That(response.Properties).IsEqualTo(Ok);
        var call = _fixture.Entity.Receives.Single();
        await Assert.That(call.SequenceNumbers.SequenceEqual([7L])).IsTrue();
        await Assert.That(call.Mode).IsEqualTo(mode);
        await Assert.That(call.SessionId).IsEqualTo("s");
    }

    [Test]
    public async Task Locked_message_has_its_token_in_network_order_and_is_complete()
    {
        var properties = ApplicationProperties(("a", "41"));
        _fixture.Entity.StoredMessages =
        [
            CreateDelivery(7, properties, Wire.Bytes(Data), Wire.Bytes(Footer)) with
            {
                State = MessageState.Deferred,
                LockToken = Token,
                LockedUntil = DateTimeOffset.FromUnixTimeMilliseconds(0x0304),
            },
        ];

        var response = _fixture.Send(Receive, ("sequence-numbers", Numbers(7)), ("receiver-settle-mode", PeekLockMode));

        await Assert.That(response.Body).EndsWith(
            Text("lock-token") + " 98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff");
        var (message, token) = ReadEntries(_fixture.LastReply).Single();
        await Assert.That(token).IsEqualTo(Token);
        var layout = SectionScanner.Scan(message);

        // Go reads the delivery count only when there is a header, so it is written even when it is zero.
        await Assert.That(layout.Header.IsEmpty).IsFalse();
        await Assert.That(Wire.Hex(layout.Header.Slice(message))).EndsWith("40 40 40 40 43");
        await Assert.That(Pairs(layout.MessageAnnotations.Slice(message))).IsEqualTo(
            "x-opt-sequence-number=55 07;x-opt-enqueue-sequence-number=55 07;x-opt-enqueued-time=83 00 00 00 00 00 00 01 02;"
            + "x-opt-message-state=54 01;x-opt-locked-until=83 00 00 00 00 00 00 03 04");

        // Go finds the token only here.
        await Assert.That(Pairs(layout.DeliveryAnnotations.Slice(message))).IsEqualTo(
            "x-opt-lock-token=98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff");
        await Assert.That(Wire.Hex(message)).EndsWith(Wire.Hex(Join(properties, Wire.Bytes(Data), Wire.Bytes(Footer))));
    }

    // A message can have only one section of delivery annotations.
    [Test]
    [Arguments("43", false)]
    [Arguments(PeekLockMode, true)]
    public async Task Delivery_annotations_of_the_sender_and_the_token_share_one_section(string mode, bool isLocked)
    {
        // The broker drops the old token of a message that is sent again.
        var annotations = DeliveryAnnotations(
            ("x-null", "40"), ("x-opt-lock-token", Wire.Write((ref AmqpWriter writer) => writer.WriteGuid(Guid.NewGuid()))), ("x-custom", Text(new string('a', 300))));
        var stored = CreateDelivery(7, annotations, Wire.Bytes(Data)) with { State = MessageState.Deferred };
        _fixture.Entity.StoredMessages = [isLocked ? stored with { LockToken = Token, LockedUntil = DateTimeOffset.UnixEpoch } : stored];

        _fixture.Send(Receive, ("sequence-numbers", Numbers(7)), ("receiver-settle-mode", mode));

        var (message, token) = ReadEntries(_fixture.LastReply).Single();
        await Assert.That(token).IsEqualTo(isLocked ? Token : null);
        var layout = SectionScanner.Scan(message);
        var pairs = new List<string> { "x-null=40", $"x-custom={Text(new string('a', 300))}" };
        if (isLocked)
        {
            pairs.Add("x-opt-lock-token=98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff");
        }

        await Assert.That(Pairs(layout.DeliveryAnnotations.Slice(message))).IsEqualTo(Join(pairs));
        await Assert.That(layout.MessageAnnotations.Offset).IsEqualTo(layout.Header.Length + layout.DeliveryAnnotations.Length);
        await Assert.That(Wire.Hex(layout.Body.Slice(message))).IsEqualTo(Data);
    }

    [Test]
    public async Task Removed_message_has_no_token_and_no_lock_time()
    {
        _fixture.Entity.StoredMessages = [CreateDelivery(7, Wire.Bytes(Data)) with { State = MessageState.Deferred, DeliveryCount = 2 }];

        _fixture.Send(Receive, ("sequence-numbers", Numbers(7)), ("receiver-settle-mode", "43"));

        var (message, token) = ReadEntries(_fixture.LastReply).Single();
        await Assert.That(token).IsNull();
        var layout = SectionScanner.Scan(message);
        await Assert.That(AmqpMessageHeader.Decode(layout.Header.Slice(message)).DeliveryCount).IsEqualTo(2u);
        await Assert.That(Pairs(layout.MessageAnnotations.Slice(message))).DoesNotContain("x-opt-locked-until");
    }

    // The engine counts them when it sends the reply, so a reply that is never sent does not count.
    [Test]
    public async Task Only_a_reply_with_received_messages_counts_as_deliveries()
    {
        _fixture.Entity.StoredMessages = [CreateDelivery(1, Wire.Bytes(Data)), CreateDelivery(2, Wire.Bytes(Data))];
        using var recorder = new MeterRecorder(_fixture.Meter);

        _fixture.Send(Receive, ("sequence-numbers", Numbers(1, 2)), ("receiver-settle-mode", PeekLockMode));
        await Assert.That(_fixture.LastMessageCount).IsEqualTo(2);

        _fixture.Send(Receive, ("sequence-numbers", Numbers(3)), ("receiver-settle-mode", PeekLockMode));
        await Assert.That(_fixture.LastMessageCount).IsEqualTo(0);

        var peeked = _fixture.Send("com.microsoft:peek-message", ("from-sequence-number", "55 01"), ("message-count", "54 02"));
        await Assert.That(peeked.Properties).IsEqualTo(Ok);
        await Assert.That(_fixture.LastMessageCount).IsEqualTo(0);
        await Assert.That(recorder.Counters).IsEqualTo("");
    }

    [Test]
    public async Task Messages_keep_the_order_of_the_request()
    {
        _fixture.Entity.StoredMessages = [.. new long[] { 9, 3, 7 }.Select(number => CreateDelivery(number, Wire.Bytes(Data)))];

        _fixture.Send(Receive, ("sequence-numbers", Numbers(9, 3, 7)), ("receiver-settle-mode", PeekLockMode));

        await Assert.That(_fixture.Entity.Receives.Single().SequenceNumbers.SequenceEqual([9L, 3L, 7L])).IsTrue();
        await Assert.That(ReadEntries(_fixture.LastReply).Select(entry => ReadNumber(entry.Message)).SequenceEqual([9L, 3L, 7L])).IsTrue();
    }

    [Test]
    [Arguments(Receive)]
    [Arguments(Cancel)]
    public async Task Request_can_have_10000_numbers_but_not_more(string operation)
    {
        var numbers = Enumerable.Range(1, MaxNumbers + 1).Select(number => (long)number).ToArray();
        _fixture.Entity.StoredMessages = [.. numbers.Select(number => CreateDelivery(number, Wire.Bytes(Data)))];

        var refused = _fixture.Send(operation, ("sequence-numbers", Numbers(numbers)), ("receiver-settle-mode", "43"));

        await AssertFailure(refused, 400, OutOfRange, "'sequence-numbers' has 10001 elements, but can have at most 10000.");
        await AssertNoCall();

        var accepted = _fixture.Send(operation, ("sequence-numbers", Numbers(numbers[..MaxNumbers])), ("receiver-settle-mode", "43"));

        await Assert.That(accepted.Properties).IsEqualTo(Ok);
        await Assert.That(_fixture.Entity.Receives.Count + _fixture.Entity.Cancellations.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments("43")]
    [Arguments(PeekLockMode)]
    public async Task Messages_that_do_not_fit_into_one_reply_are_refused_before_they_are_received(string mode)
    {
        const int BodySize = 1024 * 1024;
        const int Fitting = (ReceiveBySequenceNumberOperation.MaxReplySize / BodySize) - 1;
        _fixture.Entity.StoredMessages = [.. Enumerable.Range(1, Fitting + 1).Select(number => CreateDelivery(number, CreateBody(BodySize)))];
        var numbers = Enumerable.Range(1, Fitting + 1).Select(number => (long)number).ToArray();

        var refused = _fixture.Send(Receive, ("sequence-numbers", Numbers(numbers)), ("receiver-settle-mode", mode));

        await AssertFailure(
            refused, 403, "amqp:link:message-size-exceeded", $"at most {ReceiveBySequenceNumberOperation.MaxReplySize} bytes");
        await Assert.That(_fixture.Entity.Receives).IsEmpty();

        _fixture.Send(Receive, ("sequence-numbers", Numbers(numbers[..Fitting])), ("receiver-settle-mode", mode));

        await Assert.That(ReadEntries(_fixture.LastReply).Count).IsEqualTo(Fitting);
        await Assert.That(_fixture.LastReply.Length).IsLessThan(ReceiveBySequenceNumberOperation.MaxReplySize);
    }

    [Test]
    [Arguments("43")]
    [Arguments(PeekLockMode)]
    public async Task Messages_above_the_limit_of_the_link_are_refused_before_they_are_received(string mode)
    {
        const int Limit = 10_500;
        _fixture.Entity.StoredMessages = [.. Enumerable.Range(1, 4).Select(number => CreateDelivery(number, CreateBody(3000)))];
        _fixture.LimitReplies(Limit);

        var refused = _fixture.Send(Receive, ("sequence-numbers", Numbers(1, 2, 3, 4)), ("receiver-settle-mode", mode));

        await AssertFailure(refused, 403, "amqp:link:message-size-exceeded", $"at most {Limit} bytes");
        await Assert.That(_fixture.Entity.Receives).IsEmpty();

        _fixture.Send(Receive, ("sequence-numbers", Numbers(1, 2, 3)), ("receiver-settle-mode", mode));

        await Assert.That(ReadEntries(_fixture.LastReply).Count).IsEqualTo(3);
        await Assert.That(_fixture.LastReply.Length).IsLessThanOrEqualTo(Limit);
    }

    [Test]
    public async Task Accepted_messages_never_exceed_the_limit_of_the_link()
    {
        _fixture.Entity.StoredMessages = [CreateDelivery(1, CreateBody(300)), CreateDelivery(2, CreateBody(300))];
        var accepted = 0;
        for (var limit = 600; limit < 1500; limit++)
        {
            _fixture.LimitReplies(limit);
            var response = _fixture.SendRaw(
                [("operation", Text(Receive)), ("com.microsoft:tracking-id", Text(new string('t', 100)))],
                Map(("sequence-numbers", Numbers(1, 2)), ("receiver-settle-mode", "43")));
            if (response.Properties.StartsWith("statusCode=71 00 00 00 c8", StringComparison.Ordinal))
            {
                accepted++;
                await Assert.That(_fixture.LastReply.Length).IsLessThanOrEqualTo(limit);
            }
        }

        await Assert.That(accepted).IsBetween(1, 899);
    }

    [Test]
    public async Task Single_message_above_the_limit_of_the_link_is_returned()
    {
        _fixture.Entity.StoredMessages = [CreateDelivery(1, CreateBody(2000))];
        _fixture.LimitReplies(1000);

        _fixture.Send(Receive, ("sequence-numbers", Numbers(1)), ("receiver-settle-mode", "43"));

        await Assert.That(ReadEntries(_fixture.LastReply).Count).IsEqualTo(1);
    }

    [Test]
    public async Task Single_message_is_returned_whatever_its_size()
    {
        _fixture.Entity.StoredMessages = [CreateDelivery(1, CreateBody(ReceiveBySequenceNumberOperation.MaxReplySize + 1))];

        _fixture.Send(Receive, ("sequence-numbers", Numbers(1)), ("receiver-settle-mode", "43"));

        await Assert.That(ReadEntries(_fixture.LastReply).Count).IsEqualTo(1);
    }

    [Test]
    public async Task Size_of_a_message_with_another_number_does_not_count()
    {
        // A peek for 1 finds 5, because it returns the next message.
        _fixture.Entity.StoredMessages = [CreateDelivery(5, CreateBody(ReceiveBySequenceNumberOperation.MaxReplySize))];

        var response = _fixture.Send(Receive, ("sequence-numbers", Numbers(1, 2)), ("receiver-settle-mode", "43"));

        // The answer of the receive, not that of the size check.
        await AssertFailure(response, 404, "com.microsoft:message-not-found", "not found");
    }

    [Test]
    public async Task Sizes_are_read_in_the_session_up_to_the_first_missing_number()
    {
        _fixture.Entity.StoredMessages = [CreateDelivery(1, Wire.Bytes(Data)), CreateDelivery(3, Wire.Bytes(Data))];

        var response = _fixture.Send(
            Receive, ("sequence-numbers", Numbers(1, 2, 3)), ("receiver-settle-mode", PeekLockMode), ("session-id", Text("s")));

        await Assert.That(_fixture.Entity.Peeks.SequenceEqual([new RecordedPeek(1, "s", 1), new RecordedPeek(2, "s", 1)])).IsTrue();
        await AssertFailure(response, 404, "com.microsoft:message-not-found", "not found");
    }

    [Test]
    public async Task Messages_of_another_session_do_not_count_for_the_size()
    {
        var clocks = new BrokerClocks(new FakeTimeProvider(), new FakeTimeProvider());
        var broker = new Broker.Broker(
            clocks, new MessageRewriter(), new MessagePropertyReaderFactory(), new FakeRuleCompiler(), maxMessageSizeInKilobytes: 1024);
        await Assert.That(broker.Namespace.CreateQueue(new QueueDescription("orders") { RequiresSession = true }).IsSuccess).IsTrue();
        broker.TryGetEntity("orders", out var entity);
        const int BodySize = 1000 * 1024;
        var message = Decode(CreateBody(BodySize)).Message;
        var numbers = new long[(ReceiveBySequenceNumberOperation.MaxReplySize / BodySize) + 1];
        for (var i = 0; i < numbers.Length; i++)
        {
            var sent = entity!.Enqueue(message, new SendOptions { SessionId = "large" });
            await Assert.That(sent.Error.IsSuccess).IsTrue();
            numbers[i] = sent.SequenceNumber;
        }

        var fixture = new ManagementFixture(broker, "orders");
        TestResponse Request(string session) => fixture.Send(
            Receive, ("sequence-numbers", Numbers(numbers)), ("receiver-settle-mode", PeekLockMode), ("session-id", Text(session)));

        // The broker refuses the other session, because nobody holds its lock.
        await AssertFailure(Request("other"), 410, "com.microsoft:session-lock-lost", "session");
        await AssertFailure(Request("large"), 403, "amqp:link:message-size-exceeded", "at most");
    }

    public static IEnumerable<(string Operation, string Key, string? Value, string Condition, string Error)> InvalidValues()
    {
        foreach (var operation in (string[])[Receive, Cancel])
        {
            yield return (operation, "sequence-numbers", null, ArgumentError, "The key 'sequence-numbers' is missing.");
            yield return (operation, "sequence-numbers", "40", ArgumentError, "The key 'sequence-numbers' is missing.");
            yield return (operation, "sequence-numbers", "55 01", ArgumentError, "'sequence-numbers' is not an array of long");
            yield return (operation, "sequence-numbers", "c0 03 01 55 01", ArgumentError, "'sequence-numbers' is not an array of long");
            yield return (operation, "sequence-numbers", "e0 03 01 54 01", ArgumentError, "'sequence-numbers' is not an array of long");
            yield return (operation, "sequence-numbers", Guids(Token), ArgumentError, "'sequence-numbers' is not an array of long");
            yield return (operation, "sequence-numbers", "e0 02 00 81", ArgumentError, "'sequence-numbers' is empty");
            yield return (operation, "sequence-numbers", "e0 01 00", ArgumentError, "'sequence-numbers' is empty");
        }

        yield return (Receive, "receiver-settle-mode", null, ArgumentError, "The key 'receiver-settle-mode' is missing.");
        yield return (Receive, "receiver-settle-mode", "40", ArgumentError, "The key 'receiver-settle-mode' is missing.");
        yield return (Receive, "receiver-settle-mode", "41", ArgumentError, "'receiver-settle-mode' is not an integer");
        yield return (Receive, "receiver-settle-mode", Text("1"), ArgumentError, "'receiver-settle-mode' is not an integer");
        yield return (Receive, "receiver-settle-mode", "50 02", OutOfRange, "'receiver-settle-mode' must be 0 or 1");
        yield return (Receive, "receiver-settle-mode", "54 ff", OutOfRange, "'receiver-settle-mode' must be 0 or 1");
        yield return (Receive, "session-id", "54 01", ArgumentError, "'session-id' is not a string");
    }

    [Test]
    [MethodDataSource(nameof(InvalidValues))]
    public async Task Missing_or_wrong_value_is_refused_without_a_call(
        string operation, string key, string? value, string condition, string error)
    {
        (string Key, string Value)[] valid = operation == Cancel
            ? [("sequence-numbers", Numbers(1, 2))]
            : [("sequence-numbers", Numbers(1, 2)), ("receiver-settle-mode", PeekLockMode)];
        var body = valid.Where(entry => entry.Key != key).ToList();
        if (value is not null)
        {
            body.Add((key, value));
        }

        var response = _fixture.Send(operation, [.. body]);

        await AssertFailure(response, 400, condition, error);
        await AssertNoCall();
    }

    [Test]
    [Arguments(Receive, 1)]
    [Arguments(Receive, 2)]
    [Arguments(Cancel, 1)]
    public async Task Error_of_the_broker_is_returned(string operation, int count)
    {
        _fixture.Entity.Error = new BrokerError(BrokerErrorCode.MessageNotFound);

        var response = _fixture.Send(
            operation,
            ("sequence-numbers", Numbers([.. Enumerable.Range(1, count).Select(number => (long)number)])),
            ("receiver-settle-mode", PeekLockMode));

        await AssertFailure(response, 404, "com.microsoft:message-not-found", "The requested message was not found.");
    }

    [Test]
    public async Task Truncated_and_random_requests_never_cause_an_exception()
    {
        _fixture.Entity.StoredMessages = [CreateDelivery(1, Wire.Bytes(Data)), CreateDelivery(2, Wire.Bytes(Data)) with { LockToken = Token }];
        byte[][] requests =
        [
            CreateRequest(
                [("operation", Text(Receive))],
                Map(("sequence-numbers", Numbers(1, 2)), ("receiver-settle-mode", PeekLockMode), ("session-id", Text("s")))),
            CreateRequest([("operation", Text(Cancel))], Map(("sequence-numbers", Numbers(1, 2, 300)))),
        ];

        await AssertNeverThrows(_fixture, requests, seed: 141);
    }

    private static string Numbers(params long[] values) => Wire.Write((ref AmqpWriter writer) => writer.WriteInt64Array(values));

    private async Task AssertNoCall() => await Assert
        .That(_fixture.Entity.Peeks.Count + _fixture.Entity.Receives.Count + _fixture.Entity.Cancellations.Count)
        .IsEqualTo(0);

    /// <summary>Reads the list of a receive. Fails when a value does not have its exact type.</summary>
    private static List<(byte[] Message, Guid? Token)> ReadEntries(byte[] reply)
    {
        var body = new AmqpReader(SectionScanner.Scan(reply).Body.Slice(reply));
        body.ReadDescriptor();
        var map = body.ReadMap(out var pairs);
        if (pairs != 1 || map.PeekType() != AmqpType.String || map.ReadString() != "messages")
        {
            throw new InvalidOperationException("The body has other keys.");
        }

        var result = new List<(byte[], Guid?)>();
        var list = map.ReadList(out _);
        while (!list.AtEnd)
        {
            var entry = list.ReadMap(out pairs);
            if (entry.ReadString() != "message")
            {
                throw new InvalidOperationException("The entry does not start with the message.");
            }

            var message = entry.ReadBinary().ToArray();
            Guid? token = null;
            if (pairs == 2 && entry.ReadString() == "lock-token")
            {
                token = entry.ReadGuid();
            }

            if (!entry.AtEnd)
            {
                throw new InvalidOperationException("The entry has other keys.");
            }

            result.Add((message, token));
        }

        return result;
    }

    private static long ReadNumber(byte[] message)
    {
        AmqpMapReader.TryFind(SectionScanner.Scan(message).MessageAnnotations.Slice(message), "x-opt-sequence-number"u8, out var number);
        return new AmqpReader(number).ReadInt64();
    }
}

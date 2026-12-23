// Adapted from Azure/azure-sdk-for-js at e280a953df3c08ff06a810cb9d1320421d6604ee
//   sdk/servicebus/service-bus/test/public/ruleManager.spec.ts (list rules by page specifying page size)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Buffers;
using System.Text;
using Route127.Azure.Broker;
using static Route127.Amqp.ProtocolTests.Management.ManagementHarness;

namespace Route127.Amqp.ProtocolTests.Management;

/// <summary>
/// Raw frames to <c>orders/$management</c>, or that of a subscription, through the engine, the protocol layer and the real broker. The expected replies are
/// literal bytes, because the SDKs of Java and Go fail on another type.
/// </summary>
/// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-request-response</remarks>
public class ManagementNodeTests
{
    private const string Peek = "com.microsoft:peek-message";
    private const string Renew = "com.microsoft:renew-lock";
    private const string Settle = "com.microsoft:update-disposition";
    private const string ReceiveDeferred = "com.microsoft:receive-by-sequence-number";
    private const string BatchDelete = "com.microsoft:batch-delete-messages";
    private const string AddRule = "com.microsoft:add-rule";
    private const string RemoveRule = "com.microsoft:remove-rule";
    private const string ListRules = "com.microsoft:enumerate-rules";

    // Application properties with statusCode as an int and statusDescription "OK".
    private const string Ok200 =
        "00 53 74 c1 29 04 a1 0a 73 74 61 74 75 73 43 6f 64 65 71 00 00 00 c8 a1 11 73 74 61 74 75 73 44 65 73 63 72 69 70 74 69 6f 6e a1 02 4f 4b";

    private const string Ok204 =
        "00 53 74 c1 29 04 a1 0a 73 74 61 74 75 73 43 6f 64 65 71 00 00 00 cc a1 11 73 74 61 74 75 73 44 65 73 63 72 69 70 74 69 6f 6e a1 02 4f 4b";

    private const string EmptyMap = "00 53 77 c1 01 00";

    private readonly ManagementHarness _harness = new();

    [Test]
    [Arguments("98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff")]
    [Arguments("53 07")]
    [Arguments("80 01 02 03 04 05 06 07 08")]
    [Arguments("a1 02 69 64")]
    public async Task Message_id_comes_back_with_its_type(string messageId)
    {
        var client = await _harness.ConnectAsync();
        await client.AttachAsync();

        var reply = await client.SendAsync(Peek, PeekBody(1, 1), messageId);

        await Assert.That(Describe(reply)).IsEqualTo($"{Normalize(messageId)} | {Normalize(Ok204)} | {Normalize(EmptyMap)}");
        await client.CloseAsync();
    }

    // Java gives both links one name, and Python repeats the management address as the target of the reply link.
    [Test]
    [Arguments("mgmt", "mgmt", "orders/management-client-reply-to", "orders/management-client-reply-to")]
    [Arguments("a", "b", "orders/$management", "orders/$management")]
    [Arguments("a", "b", "address", "b")]
    [Arguments("a", "b", null, null)]
    public async Task Reply_finds_its_link(string requestName, string replyName, string? target, string? replyTo)
    {
        var client = await _harness.ConnectAsync();
        await client.AttachAsync(requestName: requestName, replyName: replyName, replyTo: target);

        var reply = await client.SendAsync(Peek, PeekBody(1, 1), replyTo: replyTo);

        await Assert.That(Describe(reply)).EndsWith(Normalize(EmptyMap));
        await client.CloseAsync();
    }

    // A client must be able to settle and renew when nothing more can be sent, also with a request that needs several frames.
    [Test]
    public async Task Request_of_several_frames_works_while_the_memory_budget_is_used()
    {
        var client = await _harness.ConnectAsync();
        await client.AttachAsync();
        _harness.Server.Memory.Limit = 0;

        var transfer = AmqpTransfer.Decode(client.Request(Peek, PeekBody(1, 1)).AsSpan(8), out var payload);
        var first = Frames.Transfer(transfer.Handle, transfer.DeliveryId, "", payload[..10], settled: true, more: true);
        await client.Protocol.SendAsync(first, Frames.Transfer(transfer.Handle, null, null, payload[10..]));

        await Assert.That(Describe(await client.ReadReplyAsync())).EndsWith(Normalize(EmptyMap));
        await Assert.That(_harness.Server.Memory.Used).IsEqualTo(0);
        await client.CloseAsync();
    }

    [Test]
    public async Task Renewal_reads_uuid_in_network_order_and_returns_an_array_of_timestamps()
    {
        var client = await _harness.ConnectAsync();
        await client.EnqueueAsync([1]);
        var (lockToken, _) = await client.ReceiveAsync();
        await client.AttachAsync();
        _harness.BrokerClock.Advance(TimeSpan.FromSeconds(30));

        var reply = await client.SendAsync(Renew, TokenBody(lockToken));

        // {"expirations": [now + 1 minute]}. The time is 0x019000000000 + 30,000 + 60,000 milliseconds.
        await Assert.That(Describe(reply)).IsEqualTo(
            $"{Normalize("a1 02 69 64")} | {Normalize(Ok200)} | "
            + Normalize("00 53 77 c1 1a 02 a1 0b 65 78 70 69 72 61 74 69 6f 6e 73 e0 0a 01 83 00 00 01 90 00 01 5f 90"));
        await client.CloseAsync();
    }

    [Test]
    public async Task Failure_has_an_int_status_and_the_condition_as_a_symbol_under_both_names()
    {
        var client = await _harness.ConnectAsync();
        await client.AttachAsync();

        var reply = await client.SendAsync(Renew, TokenBody(Guid.NewGuid()));

        var text = Describe(reply);
        await Assert.That(text).Contains(Normalize("a1 0a 73 74 61 74 75 73 43 6f 64 65 71 00 00 01 9a"));
        await Assert.That(text).Contains(String("errorCondition") + Symbol("com.microsoft:message-lock-lost"));
        await Assert.That(text).Contains(String("error-condition") + Symbol("com.microsoft:message-lock-lost"));
        await Assert.That(text).EndsWith(Normalize(EmptyMap));
        await client.CloseAsync();
    }

    [Test]
    public async Task Unknown_operation_gives_501_and_the_link_stays_usable()
    {
        var client = await _harness.ConnectAsync();
        await client.AttachAsync();

        var unknown = await client.SendAsync("com.microsoft:unknown", PeekBody(1, 1));
        var known = await client.SendAsync(Peek, PeekBody(1, 1));

        await Assert.That(Describe(unknown)).Contains(Normalize("a1 0a 73 74 61 74 75 73 43 6f 64 65 71 00 00 01 f5"));
        await Assert.That(Describe(unknown)).Contains(String("errorCondition") + Symbol("amqp:not-implemented"));
        await Assert.That(Describe(known)).Contains(Normalize(Ok204));
        await client.CloseAsync();
    }

    [Test]
    public async Task Peek_returns_a_list_of_maps_and_changes_nothing()
    {
        var client = await _harness.ConnectAsync();
        await client.EnqueueAsync([1], [2]);
        var (lockToken, received) = await client.ReceiveAsync();
        await client.AttachAsync();

        var first = await client.SendAsync(Peek, PeekBody(0, 10));
        var second = await client.SendAsync(Peek, PeekBody(0, 10));

        await Assert.That(Describe(second)).IsEqualTo(Describe(first));
        var messages = ReadMessages(first);
        await Assert.That(messages.Count).IsEqualTo(2);

        // The peeked message has no x-opt-locked-until. The rest is what the receiver got, with the same delivery count.
        await Assert.That(Convert.ToHexString(received)).Contains(Symbol("x-opt-locked-until"));
        await Assert.That(Convert.ToHexString(messages[0])).DoesNotContain(Symbol("x-opt-locked-until"));
        await Assert.That(ReadDeliveryCount(messages[0])).IsEqualTo(ReadDeliveryCount(received));
        await Assert.That(ReadDeliveryCount(messages[1])).IsEqualTo(0u);

        // The lock is still valid, and its time did not change.
        _harness.BrokerClock.Advance(TimeSpan.FromSeconds(59));
        await Assert.That(Describe(await client.SendAsync(Settle, TokenBody(lockToken, "completed")))).Contains(Normalize(Ok200));
        await Assert.That(ReadMessages(await client.SendAsync(Peek, PeekBody(0, 10))).Count).IsEqualTo(1);
        await client.CloseAsync();
    }

    [Test]
    public async Task Peek_of_251_messages_returns_250()
    {
        var client = await _harness.ConnectAsync();
        await client.EnqueueAsync([.. Enumerable.Range(0, 251).Select(number => new[] { (byte)number })]);
        await client.AttachAsync();

        await Assert.That(ReadMessages(await client.SendAsync(Peek, PeekBody(1, 251))).Count).IsEqualTo(250);
        await Assert.That(ReadMessages(await client.SendAsync(Peek, PeekBody(251, 251))).Count).IsEqualTo(1);
        await client.CloseAsync();
    }

    [Test]
    public async Task Peek_of_large_messages_stops_at_1_MiB_and_continues()
    {
        const int Count = 7;
        var client = await _harness.ConnectAsync();
        await client.EnqueueAsync([.. Enumerable.Range(1, Count).Select(number => Enumerable.Repeat((byte)number, 250_000).ToArray())]);
        await client.AttachAsync();

        var numbers = new List<byte>();
        var sizes = new List<int>();
        while (numbers.Count < Count)
        {
            var reply = await client.SendAsync(Peek, PeekBody(numbers.Count + 1, 100));
            sizes.Add(reply.Length);
            numbers.AddRange(ReadMessages(reply).Select(message => message[^1]));
        }

        await Assert.That(numbers.SequenceEqual(Enumerable.Range(1, Count).Select(number => (byte)number))).IsTrue();
        await Assert.That(sizes.Count).IsEqualTo(2);
        await Assert.That(sizes.Max()).IsLessThanOrEqualTo(1024 * 1024);
        await client.CloseAsync();
    }

    // The maximum message size is in part 2, section 2.7.3 of the specification.
    [Test]
    [Arguments(null, 3)]
    [Arguments(0ul, 3)]
    [Arguments(3000ul, 2)]
    [Arguments(10ul, 1)]
    public async Task Peek_stops_at_the_maximum_message_size_of_the_reply_link(ulong? limit, int expected)
    {
        var client = await _harness.ConnectAsync();
        await client.EnqueueAsync(new byte[1000], new byte[1000], new byte[1000]);
        await client.AttachAsync(maxReplySize: limit);

        var reply = await client.SendAsync(Peek, PeekBody(1, 100));

        await Assert.That(ReadMessages(reply).Count).IsEqualTo(expected);
        await Assert.That(expected == 1 || limit is null or 0 || (ulong)reply.Length <= limit).IsTrue();
        await client.CloseAsync();
    }

    [Test]
    public async Task Requests_that_are_sent_together_are_answered_in_order()
    {
        var client = await _harness.ConnectAsync();
        await client.AttachAsync();
        byte[][] requests = [.. Enumerable.Range(1, 100).Select(number => client.Request(Peek, PeekBody(1, 1), $"53 {number:x2}"))];

        await client.Protocol.SendAsync(requests);

        for (var number = 1; number <= requests.Length; number++)
        {
            await Assert.That(Describe(await client.ReadReplyAsync())).StartsWith($"53{number:X2} |");
        }

        await client.CloseAsync();
    }

    [Test]
    [Arguments("completed", 0, 0)]
    [Arguments("abandoned", 1, 0)]
    [Arguments("suspended", 0, 1)]
    [Arguments("defered", 1, 0)]
    public async Task Message_of_a_closed_connection_can_be_settled(string status, int left, int deadLettered)
    {
        var first = await _harness.ConnectAsync();
        await first.EnqueueAsync([1]);
        var (lockToken, _) = await first.ReceiveAsync();
        await first.CloseAsync();
        var second = await _harness.ConnectAsync();
        await second.AttachAsync();

        var reply = await second.SendAsync(Settle, TokenBody(lockToken, status));

        await Assert.That(Describe(reply)).IsEqualTo($"{Normalize("a1 02 69 64")} | {Normalize(Ok200)} | {Normalize(EmptyMap)}");
        await Assert.That(CountMessages("orders")).IsEqualTo(left);
        await Assert.That(CountMessages("orders/$DeadLetterQueue")).IsEqualTo(deadLettered);
        await second.CloseAsync();
    }

    // The outcome is that of Python. .NET leaves out delivery-failed, and Go sends false.
    [Test]
    [Arguments("00 53 27 c0 03 02 40 41", "52 01")]
    [Arguments("00 53 27 c0 03 02 41 41", "50 01")]
    [Arguments("00 53 27 c0 03 02 42 41", "70 00 00 00 01")]
    public async Task Deferred_message_is_received_by_number_and_settled(string outcome, string mode)
    {
        var client = await _harness.ConnectAsync();
        await client.EnqueueAsync([1]);
        var (firstToken, _) = await client.ReceiveAsync();
        await client.SettleAsync(Hex(outcome));
        await client.AttachAsync();

        var reply = await client.SendAsync(ReceiveDeferred, NumbersBody(mode, 1));

        // {"messages": [{"message": <binary>, "lock-token": <uuid>}]}, where d0 is a list with a size of four bytes.
        var body = Describe(reply).Split(" | ")[2];
        await Assert.That(Describe(reply)).Contains(Normalize(Ok200));
        await Assert.That(body).Contains(String("messages") + "D0");
        var message = ReadMessages(reply).Single();
        var lockToken = ReadLockToken(reply);
        await Assert.That(lockToken).IsNotEqualTo(firstToken);

        // The token is the last value, in the order of RFC 4122.
        await Assert.That(body).EndsWith(String("lock-token") + "98" + Convert.ToHexString(lockToken.ToByteArray(bigEndian: true)));
        await Assert.That(ReadDeliveryCount(message)).IsEqualTo(1u);
        await Assert.That(Convert.ToHexString(message)).Contains(Symbol("x-opt-message-state") + "5401");

        // The lock ends 1 minute after the start of the clock.
        await Assert.That(Convert.ToHexString(message)).Contains(Symbol("x-opt-locked-until") + "8300000190" + "0000EA60");
        await Assert.That(Describe(await client.SendAsync(Settle, TokenBody(lockToken, "completed")))).Contains(Normalize(Ok200));
        await Assert.That(CountMessages("orders")).IsEqualTo(0);
        await client.CloseAsync();
    }

    [Test]
    [Arguments("43")]
    [Arguments("50 00")]
    [Arguments("52 00")]
    public async Task Message_that_is_received_and_deleted_has_a_header_and_no_lock(string mode)
    {
        var client = await _harness.ConnectAsync();
        await client.EnqueueAsync([1]);
        await client.ReceiveAsync();
        await client.SettleAsync(Hex("00 53 27 c0 03 02 40 41"));
        await client.AttachAsync();

        var reply = await client.SendAsync(ReceiveDeferred, NumbersBody(mode, 1));

        var message = ReadMessages(reply).Single();
        await Assert.That(SectionScanner.Scan(message).Header.IsEmpty).IsFalse();
        await Assert.That(Convert.ToHexString(message)).DoesNotContain(Symbol("x-opt-locked-until"));
        await Assert.That(Describe(reply)).DoesNotContain(String("lock-token"));
        await Assert.That(CountMessages("orders")).IsEqualTo(0);
        await client.CloseAsync();
    }

    [Test]
    public async Task Request_with_a_number_that_is_not_deferred_gives_404_and_locks_nothing()
    {
        var client = await _harness.ConnectAsync();
        await client.EnqueueAsync([1], [2]);
        await client.ReceiveAsync();
        await client.SettleAsync(Hex("00 53 27 c0 03 02 40 41"));
        await client.AttachAsync();

        var refused = Describe(await client.SendAsync(ReceiveDeferred, NumbersBody("52 01", 1, 2)));

        await Assert.That(refused).Contains(Normalize("a1 0a 73 74 61 74 75 73 43 6f 64 65 71 00 00 01 94"));
        await Assert.That(refused).Contains(String("errorCondition") + Symbol("com.microsoft:message-not-found"));
        await Assert.That(ReadMessages(await client.SendAsync(ReceiveDeferred, NumbersBody("52 01", 1))).Count).IsEqualTo(1);
        await client.CloseAsync();
    }

    // The .NET SDK cannot ask for a page size, so the page test of JavaScript is here. Each rule has the time at which it was added.
    // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/public/ruleManager.spec.ts#L186-L233
    // https://github.com/Azure/azure-sdk-for-net/tree/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/Framing
    [Test]
    public async Task Rules_are_added_listed_one_on_each_page_and_removed()
    {
        // A true filter and an empty action.
        const string Default =
            "00 53 77 c1 56 02 a1 05 72 75 6c 65 73 c0 4c 01 c1 49 02 a1 10 72 75 6c 65 2d 64 65 73 63 72 69 70 74 69 6f "
            + "6e 00 80 00 00 01 37 00 00 00 04 c0 2a 04 00 80 00 00 00 13 70 00 00 07 45 00 80 00 00 01 37 00 00 00 05 45 "
            + "a1 08 24 44 65 66 61 75 6c 74 83 00 00 01 90 00 00 00 00";

        // The label "red", the property k = 1, and an action.
        const string Correlation =
            "00 53 77 c1 82 02 a1 05 72 75 6c 65 73 c0 78 01 c1 75 02 a1 10 72 75 6c 65 2d 64 65 73 63 72 69 70 74 69 6f "
            + "6e 00 80 00 00 01 37 00 00 00 04 c0 56 04 00 80 00 00 00 13 70 00 00 09 c0 15 09 40 40 40 40 a1 03 72 65 64 "
            + "40 40 40 c1 06 02 a1 01 6b 54 01 00 80 00 00 01 37 00 00 00 06 c0 0e 02 a1 09 53 45 54 20 61 20 3d 20 31 54 "
            + "14 a1 0f 63 6f 72 72 65 6c 61 74 69 6f 6e 52 75 6c 65 83 00 00 01 90 00 00 00 00";

        // A SQL filter and an empty action.
        const string Sql =
            "00 53 77 c1 65 02 a1 05 72 75 6c 65 73 c0 5b 01 c1 58 02 a1 10 72 75 6c 65 2d 64 65 73 63 72 69 70 74 69 6f "
            + "6e 00 80 00 00 01 37 00 00 00 04 c0 39 04 00 80 00 00 00 13 70 00 00 06 c0 0f 02 a1 0a 70 72 69 63 65 20 3e "
            + "20 31 30 54 14 00 80 00 00 01 37 00 00 00 05 45 a1 07 73 71 6c 52 75 6c 65 83 00 00 01 90 00 00 00 00";

        var client = await _harness.ConnectAsync();
        await client.AttachAsync("events/Subscriptions/audit/$management");
        var added = await client.SendAsync(AddRule, RuleBody("sqlRule", "sql-filter", "price > 10", action: null));
        await Assert.That(Describe(added)).IsEqualTo(Reply(Ok200, EmptyMap));
        added = await client.SendAsync(AddRule, RuleBody("correlationRule", "correlation-filter", "red", "SET a = 1"));
        await Assert.That(Describe(added)).IsEqualTo(Reply(Ok200, EmptyMap));

        await Assert.That(Describe(await client.SendAsync(ListRules, PageBody(skip: 0, top: 1)))).IsEqualTo(Reply(Ok200, Default));
        await Assert.That(Describe(await client.SendAsync(ListRules, PageBody(skip: 1, top: 1)))).IsEqualTo(Reply(Ok200, Correlation));
        await Assert.That(Describe(await client.SendAsync(ListRules, PageBody(skip: 2, top: 1)))).IsEqualTo(Reply(Ok200, Sql));
        await Assert.That(Describe(await client.SendAsync(ListRules, PageBody(skip: 3, top: 1)))).IsEqualTo(Reply(Ok204, EmptyMap));

        foreach (var name in (string[])["$Default", "sqlRule", "correlationRule"])
        {
            await Assert.That(Describe(await client.SendAsync(RemoveRule, NameBody(name)))).IsEqualTo(Reply(Ok200, EmptyMap));
        }

        await Assert.That(Describe(await client.SendAsync(ListRules, PageBody(skip: 0, top: 1)))).IsEqualTo(Reply(Ok204, EmptyMap));
        await client.CloseAsync();
    }

    [Test]
    public async Task Rule_operation_on_a_queue_is_refused_and_the_link_stays_usable()
    {
        var client = await _harness.ConnectAsync();
        await client.AttachAsync();

        var refused = Describe(await client.SendAsync(ListRules, PageBody(skip: 0, top: 1)));
        var peeked = await client.SendAsync(Peek, PeekBody(1, 1));

        await Assert.That(refused).Contains(Normalize("a1 0a 73 74 61 74 75 73 43 6f 64 65 71 00 00 01 90"));
        await Assert.That(refused).Contains(String("errorCondition") + Symbol("amqp:not-allowed"));
        await Assert.That(Describe(peeked)).IsEqualTo(Reply(Ok204, EmptyMap));
        await client.CloseAsync();
    }

    // The message in the dead-letter subqueue has an address of its own.
    [Test]
    public async Task Batch_delete_returns_the_count_as_an_int_and_leaves_the_subqueue_alone()
    {
        var client = await _harness.ConnectAsync();
        await client.EnqueueAsync([1], [2], [3]);
        await client.ReceiveAsync();
        await client.SettleAsync(Hex("00 53 25 45"));
        await client.AttachAsync();

        // The broker stored the messages at this time, so the limit is one millisecond later.
        var same = await client.SendAsync(BatchDelete, DeleteBody(500, 0x0190_0000_0000));
        var deleted = await client.SendAsync(BatchDelete, DeleteBody(500, 0x0190_0000_0001));
        var empty = await client.SendAsync(BatchDelete, DeleteBody(500, 0x0190_0000_0001));

        // {"message-count": count}
        const string Count = "00 53 77 c1 12 02 a1 0d 6d 65 73 73 61 67 65 2d 63 6f 75 6e 74 54 ";
        await Assert.That(Describe(same)).EndsWith($"{Normalize(Ok200)} | {Normalize(Count + "00")}");
        await Assert.That(Describe(deleted)).EndsWith($"{Normalize(Ok200)} | {Normalize(Count + "02")}");
        await Assert.That(Describe(empty)).EndsWith($"{Normalize(Ok200)} | {Normalize(Count + "00")}");
        await client.CloseAsync();

        var other = await _harness.ConnectAsync();
        await other.AttachAsync("orders/$DeadLetterQueue/$management");
        await Assert.That(Describe(await other.SendAsync(BatchDelete, DeleteBody(500, 0x0190_0000_0001)))).EndsWith(Normalize(Count + "01"));
        await other.CloseAsync();
    }

    [Test]
    public async Task Batch_delete_with_a_session_id_leaves_other_sessions_alone()
    {
        _harness.Broker.TryGetEntity("sessions", out var queue);
        foreach (var id in (string[])["s", "other", "s"])
        {
            var sent = queue!.Enqueue(new EncodedMessage(Hex("00 53 75 a0 01 01"), default), new SendOptions { SessionId = id });
            await Assert.That(sent.Error.IsSuccess).IsTrue();
        }

        var client = await _harness.ConnectAsync();
        await client.AttachAsync("sessions/$management");

        var deleted = await client.SendAsync(BatchDelete, DeleteBody(500, 0x0190_0000_0001, "s"));

        // {"message-count": 2}
        await Assert.That(Describe(deleted)).EndsWith(
            $"{Normalize(Ok200)} | {Normalize("00 53 77 c1 12 02 a1 0d 6d 65 73 73 61 67 65 2d 63 6f 75 6e 74 54 02")}");
        await Assert.That(CountMessages("sessions")).IsEqualTo(1);
        await client.CloseAsync();
    }

    // Ignoring the id would delete messages that the client did not mean.
    [Test]
    public async Task Batch_delete_with_a_session_id_is_refused_without_sessions_and_deletes_nothing()
    {
        var client = await _harness.ConnectAsync();
        await client.EnqueueAsync([1]);
        await client.AttachAsync();

        var refused = await client.SendAsync(BatchDelete, DeleteBody(500, 0x0190_0000_0001, "s"));
        var peeked = await client.SendAsync(Peek, PeekBody(1, 1));

        await Assert.That(Describe(refused)).Contains(Normalize("a1 0a 73 74 61 74 75 73 43 6f 64 65 71 00 00 01 90"));
        await Assert.That(Describe(refused)).Contains(String("errorCondition") + Symbol("amqp:not-allowed"));
        await Assert.That(Describe(peeked)).Contains(Normalize(Ok200));
        await client.CloseAsync();
    }

    [Test]
    public async Task Link_to_a_missing_entity_is_refused()
    {
        var client = await _harness.ConnectAsync();

        await client.Protocol.SendAsync(ManagementClient.AttachRequestLink("missing/$management"));

        await Assert.That((await client.Protocol.ExpectAsync<Attach>()).HasTarget).IsFalse();
        await Assert.That((await client.Protocol.ExpectAsync<Detach>()).Error?.Condition).IsEqualTo("amqp:not-found");
        await client.CloseAsync();
    }

    [After(Test)]
    public async Task Engine_caught_no_exception() => await Assert.That(_harness.Server.InternalErrors).IsEmpty();

    private int CountMessages(string path)
    {
        _harness.Broker.TryGetEntity(path, out var entity);
        return entity!.Peek(0, sessionId: null, new OutgoingDelivery[10]).Value;
    }

    private static byte[] PeekBody(long from, int count) => Encode((ref AmqpWriter writer) =>
    {
        var map = writer.BeginMap();
        writer.WriteString("from-sequence-number"u8);
        writer.WriteInt64(from);
        writer.WriteString("message-count"u8);
        writer.WriteInt32(count);
        writer.EndMap(map, 2);
    });

    private static byte[] DeleteBody(int count, long enqueuedBefore, string? sessionId = null) => Encode((ref AmqpWriter writer) =>
    {
        var map = writer.BeginMap();
        writer.WriteString("message-count"u8);
        writer.WriteInt32(count);
        writer.WriteString("enqueued-time-utc"u8);
        writer.WriteTimestamp(enqueuedBefore);
        if (sessionId is not null)
        {
            writer.WriteString("session-id"u8);
            writer.WriteString(sessionId);
        }

        writer.EndMap(map, sessionId is null ? 2 : 3);
    });

    private static byte[] PageBody(int skip, int top) => Encode((ref AmqpWriter writer) =>
    {
        var map = writer.BeginMap();
        writer.WriteString("top"u8);
        writer.WriteInt32(top);
        writer.WriteString("skip"u8);
        writer.WriteInt32(skip);
        writer.EndMap(map, 2);
    });

    private static byte[] NameBody(string name) => Encode((ref AmqpWriter writer) =>
    {
        var map = writer.BeginMap();
        writer.WriteString("rule-name"u8);
        writer.WriteString(name);
        writer.EndMap(map, 1);
    });

    /// <summary>
    /// A body as .NET sends it, which repeats the name. A correlation filter gets the condition as its label, and the property
    /// <c>k</c> with the value 1.
    /// </summary>
    private static byte[] RuleBody(string name, string filterKey, string condition, string? action) => Encode((ref AmqpWriter writer) =>
    {
        var isSql = filterKey == "sql-filter";
        var map = writer.BeginMap();
        writer.WriteString("rule-name"u8);
        writer.WriteString(name);
        writer.WriteString("rule-description"u8);
        var description = writer.BeginMap();
        writer.WriteString(filterKey);
        var filter = writer.BeginMap();
        writer.WriteString(isSql ? "expression" : "label");
        writer.WriteString(condition);
        if (!isSql)
        {
            writer.WriteString("properties"u8);
            var properties = writer.BeginMap();
            writer.WriteString("k"u8);
            writer.WriteInt32(1);
            writer.EndMap(properties, 1);
        }

        writer.EndMap(filter, isSql ? 1 : 2);
        writer.WriteString("sql-rule-action"u8);
        if (action is null)
        {
            writer.WriteNull();
        }
        else
        {
            var actionMap = writer.BeginMap();
            writer.WriteString("expression"u8);
            writer.WriteString(action);
            writer.EndMap(actionMap, 1);
        }

        writer.WriteString("rule-name"u8);
        writer.WriteString(name);
        writer.EndMap(description, 3);
        writer.EndMap(map, 2);
    });

    /// <summary>A body with one lock token, as literal bytes in the order of RFC 4122.</summary>
    private static byte[] TokenBody(Guid lockToken, string? status = null) => Encode((ref AmqpWriter writer) =>
    {
        var map = writer.BeginMap();
        writer.WriteString("lock-tokens"u8);
        writer.WriteEncoded([0xe0, 0x12, 0x01, 0x98, .. lockToken.ToByteArray(bigEndian: true)]);
        if (status is not null)
        {
            writer.WriteString("disposition-status"u8);
            writer.WriteString(status);
        }

        writer.EndMap(map, status is null ? 1 : 2);
    });

    /// <summary>A request for deferred messages, with an array of long as literal bytes.</summary>
    private static byte[] NumbersBody(string mode, params byte[] numbers) => Encode((ref AmqpWriter writer) =>
    {
        var map = writer.BeginMap();
        writer.WriteString("sequence-numbers"u8);
        writer.WriteEncoded([0xe0, (byte)(2 + numbers.Length), (byte)numbers.Length, 0x55, .. numbers]);
        writer.WriteString("receiver-settle-mode"u8);
        writer.WriteEncoded(Hex(mode));
        writer.EndMap(map, 2);
    });

    /// <summary>Returns the correlation id, the application properties and the body in hexadecimal.</summary>
    private static string Describe(byte[] reply)
    {
        var layout = SectionScanner.Scan(reply);
        var properties = AmqpMessageProperties.Decode(layout.Properties.Slice(reply));
        return $"{Convert.ToHexString(properties.CorrelationId)} | {Convert.ToHexString(layout.ApplicationProperties.Slice(reply))} | "
            + Convert.ToHexString(layout.Body.Slice(reply));
    }

    /// <summary>The result of <see cref="Describe"/> for a reply to a request with the default message id.</summary>
    private static string Reply(string applicationProperties, string body) =>
        $"{Normalize("a1 02 69 64")} | {Normalize(applicationProperties)} | {Normalize(body)}";

    /// <summary>Returns the last uuid in a reply with one locked message.</summary>
    private static Guid ReadLockToken(byte[] reply) => new(reply.AsSpan(reply.Length - 16), bigEndian: true);

    /// <summary>Returns the messages in a reply to a peek or a receive. Reading it fails when a type is not the documented one.</summary>
    private static List<byte[]> ReadMessages(byte[] reply)
    {
        var body = new AmqpReader(SectionScanner.Scan(reply).Body.Slice(reply));
        body.ReadDescriptor();
        var messages = new List<byte[]>();
        if (!AmqpMapReader.TryFind(body.Remaining, "messages"u8, out var encoded))
        {
            return messages;
        }

        var list = new AmqpReader(encoded).ReadList(out var count);
        for (var i = 0; i < count; i++)
        {
            var entry = new AmqpMapReader(list.ReadValidatedValue());
            if (!entry.MoveNext() || !entry.KeyEquals("message"u8))
            {
                throw new InvalidOperationException("An entry does not start with the key 'message'.");
            }

            messages.Add(new AmqpReader(entry.Value).ReadBinary().ToArray());
        }

        return messages;
    }

    private static uint ReadDeliveryCount(byte[] message) =>
        AmqpMessageHeader.Decode(SectionScanner.Scan(message).Header.Slice(message)).DeliveryCount;

    private static string String(string value) => Convert.ToHexString(Encode((ref AmqpWriter writer) => writer.WriteString(value)));

    private static string Symbol(string value) => Convert.ToHexString(Encode((ref AmqpWriter writer) => writer.WriteSymbol(value)));

    private static string Normalize(string hex) => Convert.ToHexString(Hex(hex));

    private static byte[] Encode(WriteAction write)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        write(ref writer);
        writer.Flush();
        writer.Dispose();
        return output.WrittenSpan.ToArray();
    }

    private delegate void WriteAction(ref AmqpWriter writer);
}

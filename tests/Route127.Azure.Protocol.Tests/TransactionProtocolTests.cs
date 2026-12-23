// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs (CrossEntityTransactionReceivesFirst)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Text;
using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using static Route127.Azure.Protocol.Tests.ExactFrames;
using static Route127.Azure.Protocol.Tests.TransactionClient;

namespace Route127.Azure.Protocol.Tests;

/// <summary>
/// Work in transactions, as raw frames through the engine and the protocol layer to the real broker. The compared replies are
/// literal bytes. <see cref="CoordinatorProtocolTests"/> has the replies to the commands.
/// </summary>
/// <remarks>AMQP 1.0 part 4, https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transactions-v1.0-os.html</remarks>
public class TransactionProtocolTests
{
    // Handles of the links. The coordinator has 0.
    private const uint Sender = 1;
    private const uint OtherSender = 2;
    private const uint Receiver = 3;

    private const uint BatchFormat = 0x80013700;
    private const string UnknownId = "00 01 02 03 04 05 06 07 08 09 0a 0b 0c 0d 0e 0f";

    private const string Released = "00 53 26 45";
    private const string Modified = "00 53 27 45";
    private const string RejectedOutcome = "00 53 25 45";

    private const string NotAllowed = "amqp:not-allowed";
    private const string Unknown = "amqp:transaction:unknown-id";

    private readonly TransactionHarness _harness = new();

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Sent_message_has_an_exact_reply_and_arrives_with_the_commit(bool isBatch)
    {
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenSenderAsync(Sender, "orders");
        var id = await client.BeginAsync();

        await client.Protocol.SendAsync(isBatch
            ? client.Transfer(Sender, TestMessage.Join(Entry("1"), Entry("2")), id, format: BatchFormat)
            : client.Message(Sender, "1", id));
        var reply = Wire.Hex(await client.Protocol.ReadDispositionAsync());

        await Assert.That(reply).IsEqualTo(DispositionOf("52 01", InTransaction(id, Accepted)));
        await Assert.That(_harness.Bodies("orders")).IsEmpty();
        await Assert.That(await client.EndAsync(id)).IsNull();
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(isBatch ? (string[])["1", "2"] : ["1"]);
        await client.Protocol.ExpectNothingElseAsync();

        static byte[] Entry(string text) => TestMessage.BatchEntry(Frames.Message(text));
    }

    // The reply has every field of the outcome, so a missing one is null.
    [Test]
    [Arguments(Accepted, Accepted, true)]
    [Arguments(Released, Released, false)]
    [Arguments(Modified, "00 53 27 c0 04 03 40 40 40", false)]
    [Arguments(RejectedOutcome, "00 53 25 c0 02 01 40", true)]
    public async Task Settled_message_has_an_exact_reply_and_changes_with_the_commit(string outcome, string expected, bool leavesQueue)
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenReceiverAsync(Receiver, "orders", credit: 1);
        var message = await client.ReceiveAsync();
        var id = await client.BeginAsync();

        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: State(id, outcome)));
        var reply = Wire.Hex(await client.Protocol.ReadDispositionAsync());

        await Assert.That(reply).IsEqualTo(DispositionOf("43", InTransaction(id, expected), isReceiver: false));
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["1"]);
        await Assert.That(await client.EndAsync(id)).IsNull();
        await Assert.That(_harness.Bodies("orders").Length).IsEqualTo(leavesQueue ? 0 : 1);
        await Assert.That(_harness.Bodies("orders/$DeadLetterQueue").Length).IsEqualTo(outcome == RejectedOutcome ? 1 : 0);
        await client.Protocol.ExpectNothingElseAsync();
    }

    // Azure's clients read both forms: a plain outcome for a message, and one inside of the transactional-state for a settlement.
    [Test]
    [Arguments("unknown", Unknown)]
    [Arguments("other connection", Unknown)]
    [Arguments("ended", Unknown)]
    [Arguments("timed out", "amqp:transaction:timeout")]
    public async Task Work_in_a_transaction_that_is_not_active_has_exact_replies(string state, string condition)
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenSenderAsync(Sender, "orders");
        await client.OpenReceiverAsync(Receiver, "orders", credit: 1);
        var message = await client.ReceiveAsync();
        var id = UnknownId;
        switch (state)
        {
            case "other connection":
                id = await (await _harness.ConnectWithCoordinatorAsync()).BeginAsync();
                break;
            case "ended":
                id = await client.BeginAsync();
                await client.EndAsync(id);
                break;
            case "timed out":
                // The time starts with the first operation.
                id = await client.BeginAsync();
                await client.SendAsync(Sender, "3", id);
                _harness.BrokerClock.Advance(TimeSpan.FromMinutes(2));
                break;
        }

        var send = client.Message(Sender, "2", id);
        var deliveryId = client.NextDeliveryId() - 1;
        await client.Protocol.SendAsync(send);
        var sent = await client.Protocol.ReadDispositionAsync();
        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: State(id, Accepted)));
        var settled = await client.Protocol.ReadDispositionAsync();

        var encodedId = deliveryId == 0 ? "43" : $"52 {deliveryId:x2}";
        await Assert.That(Wire.Hex(sent)).IsEqualTo(DispositionOf(encodedId, Rejected(condition, ReadDescription(sent))));
        await Assert.That(Wire.Hex(settled)).IsEqualTo(
            DispositionOf("43", InTransaction(id, Rejected(condition, ReadDescription(settled))), isReceiver: false));
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["1"]);

        // Neither link has ended.
        await client.Protocol.ExpectNothingElseAsync();
    }

    [Test]
    public async Task Commit_that_the_queue_refuses_rolls_back()
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenSenderAsync(Sender, "orders");
        await client.OpenReceiverAsync(Receiver, "orders", credit: 1);
        var message = await client.ReceiveAsync();
        var id = await client.BeginAsync();
        await client.SendAsync(Sender, "2", id);
        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: State(id, Accepted)));
        await client.Protocol.SkipToAsync<Disposition>();

        _harness.Namespace.UpdateQueue(new QueueDescription("orders") { LockDuration = TimeSpan.FromMinutes(1), Status = "SendDisabled" });

        await Assert.That(await client.EndAsync(id)).IsEqualTo("amqp:transaction:rollback");
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["1"]);
        await Assert.That(await client.EndAsync(id)).IsEqualTo(Unknown);
        await client.Protocol.ExpectNothingElseAsync();
    }

    [Test]
    public async Task Error_of_the_entity_is_the_reply_and_the_transaction_continues()
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectAsync();
        await client.OpenReceiverAsync(Receiver, "orders", credit: 1);
        var message = await client.ReceiveAsync();
        await client.OpenCoordinatorAsync();
        await client.OpenSenderAsync(Sender, "sessions");
        var id = await client.BeginAsync();

        // The queue requires sessions, and the message has none.
        await Assert.That(await client.SendAsync(Sender, "2", id)).IsEqualTo(NotAllowed);
        _harness.BrokerClock.Advance(TimeSpan.FromSeconds(61));
        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: State(id, Accepted)));
        var settled = await client.Protocol.ReadDispositionAsync();

        await Assert.That(ReadError(settled)).IsEqualTo("com.microsoft:message-lock-lost");
        await Assert.That(await client.EndAsync(id)).IsNull();
        await client.Protocol.ExpectNothingElseAsync();
    }

    // A client can repeat the state on the later frames.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Message_in_several_frames_is_one_message_of_the_transaction(bool hasStateOnEachFrame)
    {
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenSenderAsync(Sender, "orders");
        var id = await client.BeginAsync();
        var payload = Frames.Message("long");
        var deliveryId = client.NextDeliveryId();

        await client.Protocol.SendAsync(
            CreateFrame(payload[..3], more: true, isFirst: true),
            CreateFrame(payload[3..6], more: true, isFirst: false),
            CreateFrame(payload[6..], more: false, isFirst: false));
        var reply = Wire.Hex(await client.Protocol.ReadDispositionAsync());

        await Assert.That(reply).IsEqualTo(DispositionOf("52 01", InTransaction(id, Accepted)));
        await Assert.That(_harness.Bodies("orders")).IsEmpty();
        await client.EndAsync(id);
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["long"]);

        byte[] CreateFrame(byte[] part, bool more, bool isFirst) => Frames.Encode(
            new AmqpTransfer
            {
                Handle = Sender,
                DeliveryId = isFirst ? deliveryId : null,
                DeliveryTag = isFirst ? "t"u8 : default(AmqpOptionalBytes),
                More = more,
                State = isFirst || hasStateOnEachFrame ? State(id) : default(ReadOnlySpan<byte>),
            },
            payload: part);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task One_disposition_settles_a_range_in_the_transaction(bool fail)
    {
        await _harness.SendAsync("orders", "1", "2", "3");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenReceiverAsync(Receiver, "orders", credit: 3);
        var first = await client.ReceiveAsync();
        await client.ReceiveAsync();
        var last = await client.ReceiveAsync();
        var id = await client.BeginAsync();

        await client.Protocol.SendAsync(Frames.Disposition(first.DeliveryId, last.DeliveryId, State(id, Accepted)));
        var settled = new List<uint>();
        while (settled.Count < 3)
        {
            var frame = await client.Protocol.ReadDispositionAsync();
            await Assert.That(ReadError(frame)).IsNull();
            await Assert.That(ReadId(frame)).IsEqualTo(id);
            var reply = Disposition.Decode(new RawFrame(0, 0, frame));
            for (var delivery = reply.First; delivery <= reply.Last; delivery++)
            {
                settled.Add(delivery);
            }
        }

        await Assert.That(settled).IsEquivalentTo([first.DeliveryId, first.DeliveryId + 1, last.DeliveryId]);
        await Assert.That(await client.EndAsync(id, fail)).IsNull();
        await Assert.That(_harness.Bodies("orders").Length).IsEqualTo(fail ? 3 : 0);
    }

    [Test]
    public async Task Two_transactions_and_ordinary_messages_can_use_one_link_in_turn()
    {
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenSenderAsync(Sender, "orders");
        var first = await client.BeginAsync();
        var second = await client.BeginAsync();
        await Assert.That(first).IsNotEqualTo(second);

        await client.SendAsync(Sender, "first 1", first);
        await client.SendAsync(Sender, "second 1", second);
        await client.SendAsync(Sender, "ordinary");
        await client.SendAsync(Sender, "first 2", first);
        await client.SendAsync(Sender, "second 2", second);

        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["ordinary"]);
        await client.EndAsync(first, fail: true);
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["ordinary"]);
        await client.EndAsync(second);
        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["ordinary", "second 1", "second 2"]);
    }

    // .NET does not wait for the answer to a rollback, and can abandon the message in the next frame. It uses a request, because the
    // answer to the first outcome has settled the delivery.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpReceiver.cs#L704-L721
    [Test]
    public async Task Rollback_has_finished_before_the_next_frame()
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenReceiverAsync(Receiver, "orders", credit: 2);
        var message = await client.ReceiveAsync();
        await client.OpenManagementAsync("orders");
        var id = await client.BeginAsync();
        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: State(id, Accepted)));
        await client.Protocol.SkipToAsync<Disposition>();

        await client.Protocol.SendAsync(client.Discharge(id, fail: true), client.SettleRequest(message.LockToken, "abandoned"));

        // The reply to the request, and the message that is delivered again, arrive in any order.
        var transfers = new[] { await client.Protocol.SkipToAsync<Transfer>(), await client.Protocol.SkipToAsync<Transfer>() };
        var delivery = transfers.Single(transfer => !transfer.Settled);
        await Assert.That(ReadText(delivery.Payload)).IsEqualTo("1");
        await client.Protocol.ExpectNothingElseAsync();
    }

    [Test]
    [Arguments("detach")]
    [Arguments("end")]
    [Arguments("close")]
    [Arguments("disconnect")]
    public async Task End_of_the_coordinator_link_rolls_back_all_work(string end)
    {
        await _harness.SendAsync("orders", "1");
        var used = _harness.UsedBytes;
        var client = await _harness.ConnectAsync();
        await client.BeginSessionAsync(1);
        await client.OpenCoordinatorAsync(channel: 1);
        await client.OpenSenderAsync(Sender, "orders");
        await client.OpenReceiverAsync(Receiver, "orders", credit: 1);
        var message = await client.ReceiveAsync();
        var id = await client.BeginAsync(channel: 1);
        await client.SendAsync(Sender, "2", id);
        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: State(id, Accepted)));
        await client.Protocol.SkipToAsync<Disposition>();
        await Assert.That(_harness.UsedBytes).IsGreaterThan(used);

        switch (end)
        {
            case "detach":
                await client.Protocol.SendAsync(Frames.Detach(0, channel: 1));
                await client.Protocol.SkipToAsync<Detach>();
                break;
            case "end":
                await client.Protocol.SendAsync(Frames.End(channel: 1));
                await client.Protocol.SkipToAsync<End>();
                break;
            case "close":
                await client.Protocol.SendAsync(Frames.Close());
                await client.Protocol.SkipToAsync<Close>();
                await client.WaitForEndAsync();
                break;
            default:
                client.Protocol.Disconnect();
                await client.WaitForEndAsync();
                break;
        }

        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["1"]);
        await Assert.That(_harness.UsedBytes).IsEqualTo(used);
        if (end is "detach" or "end")
        {
            // The other links still work, and the message still has its lock.
            await Assert.That(await client.SendAsync(Sender, "3", id)).IsEqualTo(Unknown);
            await client.OpenManagementAsync("orders");
            await client.Protocol.SendAsync(client.SettleRequest(message.LockToken, "completed"));
            await Assert.That((await client.ReadReplyAsync()).Properties).IsEqualTo(ManagementFixture.Ok);
            await Assert.That(_harness.Bodies("orders")).IsEmpty();
        }
    }

    // The steps of the .NET test CrossEntityTransactionReceivesFirst.
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Transactions/TransactionLiveTests.cs#L500
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Transfer_group_receives_from_one_entity_and_sends_to_others(bool fail)
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenReceiverAsync(Receiver, "orders", credit: 1);
        var message = await client.ReceiveAsync();
        await client.OpenSenderAsync(Sender, "other");
        await client.OpenSenderAsync(OtherSender, "events");
        var id = await client.BeginAsync();

        await client.Protocol.SendAsync(Frames.Disposition(message.DeliveryId, state: State(id, Accepted)));
        await client.Protocol.SkipToAsync<Disposition>();
        await Assert.That(await client.SendAsync(Sender, "to a queue", id)).IsNull();
        await Assert.That(await client.SendAsync(OtherSender, "to a topic", id)).IsNull();
        await Assert.That(await client.EndAsync(id, fail)).IsNull();

        if (fail)
        {
            await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["1"]);

            // What a transaction left behind would arrive before these.
            await client.SendAsync(Sender, "last");
            await client.SendAsync(OtherSender, "last");
        }
        else
        {
            await Assert.That(_harness.Bodies("orders")).IsEmpty();
        }

        await Assert.That(await _harness.ReceiveAsync("other")).IsEqualTo(fail ? "last" : "to a queue");
        await Assert.That(await _harness.ReceiveAsync("events/Subscriptions/first")).IsEqualTo(fail ? "last" : "to a topic");
        await Assert.That(await _harness.ReceiveAsync("events/Subscriptions/second")).IsEqualTo(fail ? "last" : "to a topic");
    }

    [Test]
    public async Task First_entity_of_a_transfer_group_limits_the_receivers_until_the_session_ends()
    {
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenReceiverAsync(Receiver, "events/Subscriptions/first");

        // The same topic is accepted, and another entity only for a sender.
        await client.OpenReceiverAsync(10, "events/Subscriptions/second");
        await client.OpenReceiverAsync(11, "events/Subscriptions/second/$DeadLetterQueue");
        await client.OpenSenderAsync(12, "events");
        await client.OpenSenderAsync(13, "orders");
        await Assert.That(await client.GetReceiverRefusalAsync(14, "orders")).IsEqualTo(NotAllowed);

        // The entity stays after its links.
        foreach (var handle in (uint[])[Receiver, 10, 11, 12, 13])
        {
            await client.Protocol.SendAsync(Frames.Detach(handle));
            await client.Protocol.SkipToAsync<Detach>();
        }

        await Assert.That(await client.GetReceiverRefusalAsync(14, "orders")).IsEqualTo(NotAllowed);

        // .NET opens a new session after the refusal.
        await client.Protocol.SendAsync(Frames.End());
        await client.Protocol.SkipToAsync<End>();
        await client.BeginSessionAsync(1);
        await client.OpenCoordinatorAsync(channel: 1);
        await client.OpenReceiverAsync(Receiver, "orders", channel: 1);
        await client.Protocol.ExpectNothingElseAsync(channel: 1);
    }

    [Test]
    public async Task Send_in_a_transfer_group_without_a_transaction_goes_directly_to_its_entity()
    {
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenSenderAsync(Sender, "orders");
        await client.OpenSenderAsync(OtherSender, "other");

        await client.SendAsync(OtherSender, "direct");

        // A message on the way through another entity would arrive later.
        await Assert.That(_harness.Bodies("other")).IsEquivalentTo(["direct"]);
    }

    // AMQPNetLite opens the coordinator after its other links.
    [Test]
    public async Task Coordinator_after_an_entity_makes_no_transfer_group()
    {
        var client = await _harness.ConnectAsync();
        await client.OpenSenderAsync(Sender, "orders");
        await client.OpenCoordinatorAsync();
        await client.OpenSenderAsync(OtherSender, "other");
        await client.OpenReceiverAsync(Receiver, "events/Subscriptions/first");
        var id = await client.BeginAsync();

        await Assert.That(await client.SendAsync(Sender, "1", id)).IsNull();
        await Assert.That(await client.SendAsync(OtherSender, "2", id)).IsEqualTo(NotAllowed);
        await Assert.That(await client.EndAsync(id)).IsNull();

        await Assert.That(_harness.Bodies("orders")).IsEquivalentTo(["1"]);
        await Assert.That(_harness.Bodies("other")).IsEmpty();
        await client.Protocol.ExpectNothingElseAsync();
    }

    // Links to $cbs and $management do not count as the first link, and never choose the entity.
    [Test]
    public async Task Management_links_do_not_decide_about_a_transfer_group()
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectAsync();
        await client.OpenManagementAsync("other");
        await client.OpenCoordinatorAsync();
        await client.OpenReceiverAsync(Receiver, "orders", credit: 1);
        await client.ReceiveAsync();
        await client.OpenSenderAsync(Sender, "other");
        var id = await client.BeginAsync();

        await Assert.That(await client.SendAsync(Sender, "2", id)).IsNull();
        var refused = await ScheduleAsync(client, id);
        var accepted = await ScheduleAsync(client, null);

        await Assert.That(refused.Properties).Contains(Text(NotAllowed));
        await Assert.That(accepted.Properties).IsEqualTo(ManagementFixture.Ok);
        await Assert.That(await client.EndAsync(id)).IsNull();
        await Assert.That(await _harness.ReceiveAsync("other")).IsEqualTo("2");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Scheduling_belongs_to_the_transaction(bool fail)
    {
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenManagementAsync("orders");
        var id = await client.BeginAsync();

        var (properties, _) = await ScheduleAsync(client, id);

        await Assert.That(properties).IsEqualTo(ManagementFixture.Ok);
        await Assert.That(_harness.Bodies("orders")).IsEmpty();
        await Assert.That(await client.EndAsync(id, fail)).IsNull();
        await Assert.That(_harness.Bodies("orders").Length).IsEqualTo(fail ? 0 : 1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Cancelling_belongs_to_the_transaction(bool fail)
    {
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenManagementAsync("orders");
        await ScheduleAsync(client, null);
        var id = await client.BeginAsync();

        var (properties, _) = await client.RequestAsync(
            "com.microsoft:cancel-scheduled-message", id,
            ("sequence-numbers", Wire.Write((ref AmqpWriter writer) => writer.WriteInt64Array([1]))));

        await Assert.That(properties).IsEqualTo(ManagementFixture.Ok);
        await Assert.That(_harness.Bodies("orders").Length).IsEqualTo(1);
        await Assert.That(await client.EndAsync(id, fail)).IsNull();
        await Assert.That(_harness.Bodies("orders").Length).IsEqualTo(fail ? 1 : 0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Update_of_a_disposition_belongs_to_the_transaction(bool fail)
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenReceiverAsync(Receiver, "orders", credit: 1);
        var message = await client.ReceiveAsync();
        await client.OpenManagementAsync("orders");
        var id = await client.BeginAsync();

        await client.Protocol.SendAsync(client.SettleRequest(message.LockToken, "completed", id));
        var (properties, _) = await client.ReadReplyAsync();

        await Assert.That(properties).IsEqualTo(ManagementFixture.Ok);
        await Assert.That(_harness.Bodies("orders").Length).IsEqualTo(1);
        await Assert.That(await client.EndAsync(id, fail)).IsNull();
        await Assert.That(_harness.Bodies("orders").Length).IsEqualTo(fail ? 1 : 0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task State_of_a_session_belongs_to_the_transaction(bool fail)
    {
        const string NewState = "a0 02 09 08";
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.Protocol.SendAsync(AttachToSession(Receiver, "sessions", "s"));
        await client.Protocol.SkipToAsync<Attach>();
        await client.OpenManagementAsync("sessions");
        var id = await client.BeginAsync();

        var (properties, _) = await client.RequestAsync(
            "com.microsoft:set-session-state", id, ("session-id", TestMessage.Text("s")), ("session-state", NewState));
        await Assert.That(properties).IsEqualTo(ManagementFixture.Ok);
        await Assert.That(await ReadAsync()).DoesNotContain(NewState);
        await Assert.That(await client.EndAsync(id, fail)).IsNull();

        var state = await ReadAsync();
        await Assert.That(state.Contains(NewState, StringComparison.Ordinal)).IsEqualTo(!fail);

        async Task<string> ReadAsync() =>
            (await client.RequestAsync("com.microsoft:get-session-state", null, ("session-id", TestMessage.Text("s")))).Body;
    }

    // .NET adds the id to every request in a transaction scope, so these run at once, whatever the id is.
    [Test]
    public async Task Renewal_and_peek_ignore_the_transaction()
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenReceiverAsync(Receiver, "orders", credit: 1);
        var message = await client.ReceiveAsync();
        await client.OpenManagementAsync("orders");

        var renewal = await client.RequestAsync("com.microsoft:renew-lock", UnknownId, ("lock-tokens", ManagementFixture.Guids(message.LockToken)));
        var peek = await client.RequestAsync(
            "com.microsoft:peek-message", UnknownId, ("from-sequence-number", "81 00 00 00 00 00 00 00 00"), ("message-count", "71 00 00 00 0a"));
        var schedule = await ScheduleAsync(client, UnknownId);

        await Assert.That(renewal.Properties).IsEqualTo(ManagementFixture.Ok);
        await Assert.That(peek.Properties).IsEqualTo(ManagementFixture.Ok);
        await Assert.That(schedule.Properties).Contains(Text(Unknown));
        await Assert.That(_harness.Bodies("orders").Length).IsEqualTo(1);
    }

    // It asks for messages that are received in a transaction (AMQP 1.0 part 4, section 4.4.3). No SDK sends it.
    [Test]
    public async Task Transaction_id_of_a_flow_is_ignored()
    {
        await _harness.SendAsync("orders", "1");
        var client = await _harness.ConnectWithCoordinatorAsync();
        await client.OpenReceiverAsync(Receiver, "orders", credit: 0);

        await client.Protocol.SendAsync(Frames.Encode(new AmqpFlow
        {
            NextIncomingId = 1,
            IncomingWindow = 5_000,
            OutgoingWindow = 5_000,
            Handle = Receiver,
            DeliveryCount = 0,
            LinkCredit = 1,
            Properties = EntityLinkFixture.Map(("txn-id", $"a0 10 {UnknownId}")),
        }));

        await Assert.That((await client.ReceiveAsync()).Text).IsEqualTo("1");
        await client.Protocol.ExpectNothingElseAsync();
    }

    [After(Test)]
    public async Task Engine_caught_no_exception() => await Assert.That(_harness.Server.InternalErrors).IsEmpty();

    private static Task<(string Properties, string Body)> ScheduleAsync(TransactionClient client, string? id)
    {
        // One hour after the start of the clock.
        var message = TestMessage.Join(
            TestMessage.Annotations(("x-opt-scheduled-enqueue-time", "83 00 00 00 00 00 36 ee 80")), Frames.Message("later"));
        var entry = ManagementFixture.Map(("message", Wire.Write((ref AmqpWriter writer) => writer.WriteBinary(message))));
        return client.RequestAsync("com.microsoft:schedule-message", id, ("messages", List8(entry, 1)));
    }

    private static byte[] AttachToSession(uint handle, string address, string session)
    {
        var source = Wire.Bytes(Wire.Write((ref AmqpWriter writer) => new AmqpSource
        {
            Address = Encoding.UTF8.GetBytes(address).AsSpan(),
            Filter = EntityLinkFixture.Map(("com.microsoft:session-filter", TestMessage.Text(session))),
        }.WriteTo(ref writer)));
        return Frames.Encode(new AmqpAttach
        {
            Name = "session"u8, Handle = handle, IsReceiver = true, Source = source, Target = Frames.Target("client"),
        });
    }

    private static string Text(string symbol) => Wire.Hex(Encoding.ASCII.GetBytes(symbol));

    /// <summary>Returns the id of a disposition with a transactional-state.</summary>
    private static string ReadId(byte[] frame) =>
        Wire.Hex(AmqpTransactionalState.Decode(AmqpDisposition.Decode(frame).State).TransactionId);

    private static string? ReadError(byte[] frame) =>
        ReadRejected(frame) is { IsEmpty: false } error ? Encoding.ASCII.GetString(AmqpError.Decode(error).Condition) : null;

    private static string ReadDescription(byte[] frame) => Encoding.ASCII.GetString(AmqpError.Decode(ReadRejected(frame)).Description.Value);

    /// <summary>Returns the encoded error of a rejected outcome, inside of a transactional-state or not, or empty.</summary>
    private static ReadOnlySpan<byte> ReadRejected(byte[] frame)
    {
        var state = AmqpDisposition.Decode(frame).State;
        if (AmqpDescriptor.Peek(state).Code == AmqpDescriptor.TransactionalState)
        {
            state = AmqpTransactionalState.Decode(state).Outcome;
        }

        return AmqpDescriptor.Peek(state).Code == AmqpDescriptor.Rejected ? AmqpRejected.Decode(state).Error : default;
    }
}

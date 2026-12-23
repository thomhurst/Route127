namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>Single deliveries in both directions (part 2, sections 2.6.12 and 2.7.5).</summary>
/// <remarks>
/// Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/messaging/TransferTest.java
/// Left out: transactions, which <c>TransactionProtocolTests</c> in <c>Route127.Azure.Protocol.Tests</c> covers, and durable messages, because nothing is kept after a restart.
/// </remarks>
public class TransferTests
{
    // transferHandleUnspecified, L106.
    [Test]
    public async Task Refuses_a_transfer_without_a_handle()
    {
        var (_, connection) = await OpenSenderAsync();

        await connection.Client.SendAsync(Frames.Raw([0x00, 0x53, 0x14, 0x45]));

        await connection.Client.ExpectCloseAsync("amqp:decode-error");
    }

    // transferDeliveryIdUnspecified, L138, and transferDeliveryTagUnspecified, L170. No source shows what Azure does.
    [Test]
    [Arguments(null, "t")]
    [Arguments(0u, null)]
    [Category("Unconfirmed")]
    public async Task Detaches_for_a_delivery_without_an_id_or_a_tag(uint? id, string? tag)
    {
        var (server, connection) = await OpenSenderAsync();

        await connection.Client.SendAsync(Frames.Transfer(0, id, tag, Frames.Message("m")));

        await Assert.That((await connection.Client.ExpectAsync<Detach>()).Error?.Condition).IsEqualTo("amqp:invalid-field");
        await connection.Client.ExpectNothingElseAsync();
        await Assert.That(server.Node.Messages).IsEmpty();
    }

    // transferUnsettled, L203, transferReceiverSettleModeFirst, L327, and transferReceiverSettleModeSecond, L356. Python senders
    // ask for mode 1 and ignore every disposition that is not settled. So the first one is always settled, also when the
    // specification wants the receiver to wait for the sender. Do not change this:
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/sender.py#L120-L122
    [Test]
    [Arguments(AmqpReceiverSettleMode.First, null)]
    [Arguments(AmqpReceiverSettleMode.First, AmqpReceiverSettleMode.First)]
    [Arguments(AmqpReceiverSettleMode.First, AmqpReceiverSettleMode.Second)]
    [Arguments(AmqpReceiverSettleMode.Second, null)]
    [Arguments(AmqpReceiverSettleMode.Second, AmqpReceiverSettleMode.Second)]
    public async Task Settles_a_delivery_at_once_in_every_mode(AmqpReceiverSettleMode link, AmqpReceiverSettleMode? transfer)
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachSenderAsync(attach: Frames.AttachSender(0, receiverSettleMode: link));

        await connection.Client.SendAsync(Frames.Transfer(0, 4, "t", Frames.Message("m"), receiverSettleMode: transfer));

        await Assert.That(await connection.Client.ExpectAsync<Disposition>())
            .IsEqualTo(new Disposition(IsReceiver: true, 4, 4, Settled: true, AmqpDescriptor.Accepted, null));
        await connection.Client.ExpectNothingElseAsync();
    }

    // transferWithoutPayload, L230. Qpid refuses it. For the engine this is an empty message, and the endpoint decides.
    [Test]
    public async Task Passes_on_a_transfer_without_a_payload()
    {
        var (server, connection) = await OpenSenderAsync();

        await connection.Client.SendAsync(Frames.Transfer(0, 0, "t", []));

        await Assert.That((await connection.Client.ExpectAsync<Disposition>()).Settled).IsTrue();
        await Assert.That(server.Node.Messages.Single().Payload).IsEmpty();
    }

    // transferMessagesWithTheSameDeliveryTagOnSeparateLinksBelongingToTheSameSession, L266.
    [Test]
    public async Task Two_links_can_use_the_same_tag()
    {
        var (server, connection) = await OpenSenderAsync();
        await connection.Client.AttachSenderAsync(1);

        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, "t", Frames.Message("a")), Frames.Transfer(1, 1, "t", Frames.Message("b")));

        await ExpectAcceptedAsync(connection, 2);
        await Assert.That(server.Node.Texts).IsEqualTo("a b");
    }

    // presettledPipelined, L392.
    [Test]
    public async Task Accepts_a_settled_message_in_the_first_write_of_a_connection()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();

        await connection.Client.SendAsync(
            Frames.AmqpHeader,
            Frames.Open(),
            Frames.Begin(),
            Frames.AttachSender(0),
            Frames.Transfer(0, 0, "t", Frames.Message("m"), settled: true),
            Frames.Close());

        await connection.Client.ExpectBytesAsync(Frames.AmqpHeader);
        await connection.Client.ExpectAsync<Open>();
        await connection.Client.ExpectAsync<Begin>();
        await connection.Client.ExpectAsync<Attach>();
        await connection.Client.ExpectAsync<Flow>();
        await connection.Client.ExpectAsync<Close>();
        await Assert.That(server.Node.Texts).IsEqualTo("m");
    }

    // receiveTransferUnsettled, L524, receiveTransferReceiverSettleFirst, L562, receiveTransferReceiverSettleSecond, L599, and
    // receiveTransferReceiverSettleSecondWithRejectedOutcome, L645.
    [Test]
    [Arguments(AmqpReceiverSettleMode.First, AmqpDescriptor.Accepted)]
    [Arguments(AmqpReceiverSettleMode.Second, AmqpDescriptor.Accepted)]
    [Arguments(AmqpReceiverSettleMode.Second, AmqpDescriptor.Rejected)]
    public async Task Answers_an_unsettled_outcome_with_a_settled_one(AmqpReceiverSettleMode mode, ulong outcome)
    {
        var (_, connection) = await ReceiveOneAsync(Frames.AttachReceiver(0, receiverSettleMode: mode));

        await connection.Client.SendAsync(Frames.Disposition(0, state: [0x00, 0x53, (byte)outcome, 0x45]));

        await Assert.That(await connection.Client.ExpectAsync<Disposition>())
            .IsEqualTo(new Disposition(IsReceiver: false, 0, 0, Settled: true, outcome, null));

        // The client settles too. There is nothing left to answer.
        await connection.Client.SendAsync(Frames.Disposition(0, state: [0x00, 0x53, (byte)outcome, 0x45], settled: true));
        await connection.Client.ExpectNothingElseAsync();
    }

    // receiveTransferReceiverIndicatesNonTerminalDeliveryState, L746.
    [Test]
    public async Task A_state_that_is_not_an_outcome_leaves_the_delivery_open()
    {
        var (server, connection) = await ReceiveOneAsync(Frames.AttachReceiver(0));

        // received, with section 0 and offset 5
        await connection.Client.SendAsync(Frames.Disposition(0, state: [0x00, 0x53, 0x23, 0xc0, 0x04, 0x02, 0x43, 0x53, 0x05]));
        await connection.Client.ExpectNothingElseAsync();
        await Assert.That(server.Node.Outcomes).IsEmpty();

        await connection.Client.SendAsync(Frames.Disposition(0, state: AmqpAccepted.Encoded));
        await Assert.That((await connection.Client.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
    }

    // receiveTransferSenderSettleModeSettled, L816.
    [Test]
    public async Task Sends_settled_when_the_client_asks_for_it()
    {
        var server = new ProtocolServer();
        server.Node.Put("m");
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachReceiverAsync(attach: Frames.AttachReceiver(0, senderSettleMode: AmqpSenderSettleMode.Settled));

        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 1));

        await Assert.That((await connection.Client.ExpectAsync<Transfer>()).Settled).IsTrue();
    }

    // transfersWithDuplicateUnsettledDeliveryTag, L857. The specification forbids it, and Qpid ends the link. The .NET SDK sends its
    // requests with empty tags, so an error could break it. No source shows what Azure does. We track deliveries by their id.
    [Test]
    [Arguments("")]
    [Arguments("t")]
    [Category("Unconfirmed")]
    public async Task Accepts_two_open_deliveries_with_the_same_tag(string tag)
    {
        var (server, connection) = await OpenSenderAsync();

        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, tag, Frames.Message("a")), Frames.Transfer(0, 1, tag, Frames.Message("b")));

        await ExpectAcceptedAsync(connection, 2);
        await Assert.That(server.Node.Texts).IsEqualTo("a b");
    }

    // deliveryTagCanBeReusedAfterDeliveryIsSettled, L918.
    [Test]
    public async Task A_tag_can_be_used_again_after_its_delivery_is_settled()
    {
        var (server, connection) = await OpenSenderAsync();

        await connection.Client.SendAsync(Frames.Transfer(0, 0, "t", Frames.Message("a"), settled: true));
        await connection.Client.SendAsync(Frames.Transfer(0, 1, "t", Frames.Message("b")));

        await Assert.That((await connection.Client.ExpectAsync<Disposition>()).First).IsEqualTo(1u);
        await Assert.That(server.Node.Texts).IsEqualTo("a b");
    }

    // exceedMaxMessageSizeLimit, L960. Qpid detaches the link. No source shows what Azure does.
    [Test]
    [Category("Unconfirmed")]
    public async Task Rejects_a_message_above_the_maximum_size_and_keeps_the_link()
    {
        var server = new ProtocolServer(new TestNode { MaxMessageSize = 1_000 });
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        var (attach, _) = await connection.Client.AttachSenderAsync();

        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, "a", Frames.Message(new byte[993])), Frames.Transfer(0, 1, "b", Frames.Message(new byte[992])));

        await Assert.That(attach.MaxMessageSize).IsEqualTo(1_000ul);
        var rejected = await connection.Client.ExpectAsync<Disposition>();
        await Assert.That((rejected.First, rejected.State, rejected.Error?.Condition))
            .IsEqualTo((0u, AmqpDescriptor.Rejected, "amqp:link:message-size-exceeded"));
        await Assert.That((await connection.Client.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
    }

    // transferMultipleDeliveries, L1027.
    [Test]
    public async Task Accepts_several_deliveries_in_one_write()
    {
        var (server, connection) = await OpenSenderAsync();

        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, "A", Frames.Message("a")),
            Frames.Transfer(0, 1, "B", Frames.Message("b")),
            Frames.Transfer(0, 2, "C", Frames.Message("c")));

        await ExpectAcceptedAsync(connection, 3);
        await Assert.That(server.Node.Texts).IsEqualTo("a b c");
        await connection.Client.CloseAsync();
    }

    // receiveMultipleDeliveries, L1113.
    [Test]
    public async Task One_disposition_settles_several_deliveries()
    {
        var server = new ProtocolServer();
        server.Node.Put("a", "b", "c");
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachReceiverAsync();
        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 3));
        for (var id = 0u; id < 3; id++)
        {
            await Assert.That((await connection.Client.ExpectAsync<Transfer>()).DeliveryId).IsEqualTo(id);
        }

        await connection.Client.SendAsync(Frames.Disposition(0, 2, AmqpAccepted.Encoded, settled: true));

        await connection.Client.ExpectNothingElseAsync();
        await Assert.That(string.Join(' ', server.Node.Outcomes.Select(outcome => outcome.DeliveryId))).IsEqualTo("0 1 2");
    }

    // transferOnUnattachedHandle, L1253.
    [Test]
    public async Task Ends_the_session_for_a_handle_that_is_not_attached()
    {
        var (_, connection) = await OpenSenderAsync();

        await connection.Client.SendAsync(Frames.Transfer(9, 0, "t", Frames.Message("m")));

        await Assert.That((await connection.Client.ExpectAsync<End>()).Error?.Condition).IsEqualTo("amqp:session:unattached-handle");
    }

    private static async Task<(ProtocolServer Server, ServerConnection Connection)> OpenSenderAsync()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachSenderAsync();
        return (server, connection);
    }

    private static async Task<(ProtocolServer Server, ServerConnection Connection)> ReceiveOneAsync(byte[] attach)
    {
        var server = new ProtocolServer();
        server.Node.Put("m");
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachReceiverAsync(attach: attach);
        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 1));
        var transfer = await connection.Client.ExpectAsync<Transfer>();
        await Assert.That((transfer.DeliveryId, transfer.Settled)).IsEqualTo((0u, false));
        return (server, connection);
    }

    // The server may put several answers into one frame.
    private static async Task ExpectAcceptedAsync(ServerConnection connection, uint count)
    {
        for (var next = 0u; next < count;)
        {
            var disposition = await connection.Client.ExpectAsync<Disposition>();
            await Assert.That((disposition.First, disposition.Settled, disposition.State)).IsEqualTo((next, true, AmqpDescriptor.Accepted));
            next = disposition.Last + 1;
        }
    }
}

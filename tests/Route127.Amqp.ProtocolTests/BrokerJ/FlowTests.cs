namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>The flow frame, credit and drain (part 2, sections 2.5.6, 2.6.7 to 2.6.10 and 2.7.4).</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport/link/FlowTest.java</remarks>
public class FlowTests
{
    // emptyFlow, L61.
    [Test]
    public async Task Refuses_a_flow_without_its_mandatory_fields()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.BeginAsync();

        await connection.Client.SendAsync(Frames.Raw([0x00, 0x53, 0x13, 0x45]));

        await connection.Client.ExpectCloseAsync("amqp:decode-error");
    }

    // sessionEchoFlow, L89.
    [Test]
    public async Task Answers_an_echo_request_for_the_session()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.BeginAsync();

        await connection.Client.SendAsync(Frames.SessionFlow(echo: true));

        await Assert.That((await connection.Client.ExpectAsync<Flow>()).Handle).IsNull();
    }

    // linkEchoFlow, L114.
    [Test]
    public async Task Answers_an_echo_request_for_a_link()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachReceiverAsync(2);

        await connection.Client.SendAsync(Frames.LinkFlow(2, credit: 7, echo: true));

        var flow = await connection.Client.ExpectAsync<Flow>();
        await Assert.That((flow.Handle, flow.DeliveryCount, flow.LinkCredit)).IsEqualTo((2u, 0u, 7u));
    }

    // synchronousGet, L144.
    [Test]
    public async Task One_credit_gives_one_message()
    {
        var connection = await OpenReceiverAsync("a", "b");

        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 1));

        await Assert.That(await ReceiveAsync(connection)).IsEqualTo("a");
        await connection.Client.ExpectNothingElseAsync();
    }

    // drainEmptyQueue, L182.
    [Test]
    public async Task Draining_without_messages_uses_up_the_credit()
    {
        var connection = await OpenReceiverAsync();

        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 5, drain: true));

        await ExpectDrainedAsync(connection, deliveryCount: 5);
    }

    // flowWithUnknownHandle, L213.
    [Test]
    public async Task Ends_the_session_for_an_unknown_handle()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.BeginAsync();

        await connection.Client.SendAsync(Frames.LinkFlow(9, credit: 1));

        await Assert.That((await connection.Client.ExpectAsync<End>()).Error?.Condition).IsEqualTo("amqp:session:unattached-handle");
    }

    // flowWithRewoundNextOutgoingIdEndsSession, L239, but the opposite result. The Python SDK counts deliveries and not frames, so
    // its id is lower than ours after a message of several frames. Do not end the session here:
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/session.py#L315-L317
    [Test]
    public async Task Takes_over_an_id_that_goes_backwards()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.BeginAsync(begin: Frames.Begin(nextOutgoingId: 100));

        await connection.Client.SendAsync(Frames.SessionFlow(echo: true, nextOutgoingId: 90));

        await Assert.That((await connection.Client.ExpectAsync<Flow>()).NextIncomingId).IsEqualTo(90u);
        await connection.Client.ExpectNothingElseAsync();
    }

    // synchronousGetWithTimeoutEmptyQueue, L275.
    [Test]
    public async Task Draining_later_gives_back_credit_that_was_not_used()
    {
        var connection = await OpenReceiverAsync();
        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 1, echo: true));
        await Assert.That((await connection.Client.ExpectAsync<Flow>()).LinkCredit).IsEqualTo(1u);

        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 1, drain: true));

        await ExpectDrainedAsync(connection, deliveryCount: 1);
    }

    // synchronousGetWithTimeoutNonEmptyQueue, L326. The drain request crosses with the message.
    [Test]
    public async Task Draining_after_the_message_has_arrived_is_answered_too()
    {
        var connection = await OpenReceiverAsync("a");
        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 1));
        await Assert.That(await ReceiveAsync(connection)).IsEqualTo("a");

        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 1, drain: true, nextIncomingId: 2));

        await ExpectDrainedAsync(connection, deliveryCount: 1);
    }

    // asynchronousNotification, L395.
    [Test]
    public async Task Renewed_credit_gives_the_next_message()
    {
        var connection = await OpenReceiverAsync("a", "b", "c");

        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 1));
        await Assert.That(await ReceiveAsync(connection)).IsEqualTo("a");
        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 1, deliveryCount: 1, nextIncomingId: 2));
        await Assert.That(await ReceiveAsync(connection)).IsEqualTo("b");

        await connection.Client.ExpectNothingElseAsync();
        await connection.Client.SendAsync(Frames.Detach(0));
        await connection.Client.ExpectAsync<Detach>();
    }

    // stoppingALink, L460.
    [Test]
    public async Task A_credit_of_zero_stops_the_link()
    {
        var connection = await OpenReceiverAsync("a", "b", "c");
        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 1));
        await ReceiveAsync(connection);

        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 0, deliveryCount: 1, echo: true, nextIncomingId: 2));

        var flow = await connection.Client.ExpectAsync<Flow>();
        await Assert.That((flow.Handle, flow.DeliveryCount, flow.LinkCredit)).IsEqualTo((0u, 1u, 0u));
        await connection.Client.ExpectNothingElseAsync();
    }

    // drainWithMultipleMessages, L548.
    [Test]
    public async Task Draining_sends_what_is_there_first()
    {
        var connection = await OpenReceiverAsync("a", "b");

        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 10, drain: true));

        await Assert.That(await ReceiveAsync(connection)).IsEqualTo("a");
        await Assert.That(await ReceiveAsync(connection)).IsEqualTo("b");
        await ExpectDrainedAsync(connection, deliveryCount: 10);
    }

    private static async Task<ServerConnection> OpenReceiverAsync(params string[] messages)
    {
        var server = new ProtocolServer();
        server.Node.Put(messages);
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachReceiverAsync();
        return connection;
    }

    private static async Task<string> ReceiveAsync(ServerConnection connection) =>
        System.Text.Encoding.UTF8.GetString((await connection.Client.ExpectAsync<Transfer>()).Payload.AsSpan(8));

    private static async Task ExpectDrainedAsync(ServerConnection connection, uint deliveryCount)
    {
        var flow = await connection.Client.ExpectAsync<Flow>();
        await Assert.That((flow.Handle, flow.DeliveryCount, flow.LinkCredit, flow.Drain)).IsEqualTo((0u, deliveryCount, 0u, true));
        await connection.Client.ExpectNothingElseAsync();
    }
}

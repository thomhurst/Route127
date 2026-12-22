namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>Deliveries of several frames (part 2, section 2.6.14).</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/messaging/MultiTransferTest.java</remarks>
public class MultiTransferTests
{
    // multiTransferMessage, L68, and multiTransferMessageOmittingOptionalTagAndID, L161.
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Joins_the_frames_of_a_message(bool repeatsIdAndTag)
    {
        var (server, connection) = await OpenAsync();
        var message = Frames.Message("one message");
        uint? id = repeatsIdAndTag ? 0 : null;
        var tag = repeatsIdAndTag ? "t" : null;

        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, "t", message.AsSpan(0, 5), more: true),
            Frames.Transfer(0, id, tag, message.AsSpan(5, 5), more: true),
            Frames.Transfer(0, id, tag, message.AsSpan(10)));

        await ExpectOneAcceptedAsync(connection);
        await Assert.That(server.Node.Texts).IsEqualTo("one message");
    }

    // multiTransferMessageHavingTransfersWithoutPayload, L111.
    [Test]
    public async Task Frames_without_a_payload_add_nothing()
    {
        var (server, connection) = await OpenAsync();

        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, "t", Frames.Message("m"), more: true), Frames.Transfer(0, null, null, [], more: true), Frames.Transfer(0, null, null, []));

        await ExpectOneAcceptedAsync(connection);
        await Assert.That(server.Node.Texts).IsEqualTo("m");
    }

    // abortMultiTransferMessage, L220.
    [Test]
    public async Task Forgets_an_aborted_message()
    {
        var (server, connection) = await OpenAsync();

        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, "a", Frames.Message("aborted"), more: true),
            Frames.Transfer(0, null, null, [], aborted: true),
            Frames.Transfer(0, 1, "b", Frames.Message("complete")));

        await Assert.That((await connection.Client.ExpectAsync<Disposition>()).First).IsEqualTo(1u);
        await connection.Client.ExpectNothingElseAsync();
        await Assert.That(server.Node.Texts).IsEqualTo("complete");
    }

    // multiTransferInterleaved, L262.
    [Test]
    public async Task Two_links_can_send_at_the_same_time()
    {
        var (server, connection) = await OpenAsync();
        await connection.Client.AttachSenderAsync(1);
        var first = Frames.Message("first message");
        var second = Frames.Message("second message");

        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, "a", first.AsSpan(0, 10), more: true),
            Frames.Transfer(1, 1, "b", second.AsSpan(0, 10), more: true),
            Frames.Transfer(0, 0, "a", first.AsSpan(10)),
            Frames.Transfer(1, 1, "b", second.AsSpan(10)));

        await connection.Client.ExpectAsync<Disposition>();
        await Assert.That(server.Node.Texts).Contains("first message");
        await connection.Client.SendAsync(Frames.Detach(1));
        await connection.Client.SkipToAsync<Detach>();
        await Assert.That(server.Node.Texts).IsEqualTo("first message second message");
    }

    // illegallyInterleavedMultiTransferOnSingleLink, L367. No source shows which error Azure sends.
    [Test]
    [Category("Unconfirmed")]
    public async Task One_link_cannot_send_two_messages_at_the_same_time()
    {
        var (server, connection) = await OpenAsync();

        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, "a", Frames.Message("a"), more: true, settled: true),
            Frames.Transfer(0, 1, "b", Frames.Message("b"), more: true, settled: true),
            Frames.Transfer(0, 0, "a", []),
            Frames.Transfer(0, 1, "b", []));

        await Assert.That((await connection.Client.ExpectAsync<Detach>()).Error?.Condition).IsEqualTo("amqp:not-allowed");
        await connection.Client.ExpectNothingElseAsync();
        await Assert.That(server.Node.Messages).IsEmpty();
    }

    private static async Task<(ProtocolServer Server, ServerConnection Connection)> OpenAsync()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachSenderAsync();
        return (server, connection);
    }

    private static async Task ExpectOneAcceptedAsync(ServerConnection connection)
    {
        await Assert.That(await connection.Client.ExpectAsync<Disposition>())
            .IsEqualTo(new Disposition(IsReceiver: true, 0, 0, Settled: true, AmqpDescriptor.Accepted, null));
        await connection.Client.ExpectNothingElseAsync();
    }
}

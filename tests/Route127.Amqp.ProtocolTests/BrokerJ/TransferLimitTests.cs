namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>Limits on what a client sends, but with the opposite result: the link stays open.</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/extensions/qpid/message/TransferLimitTest.java</remarks>
public class TransferLimitTests
{
    // transferLimitExceededClosesLink, L63. The limit of Qpid is on the frames of one delivery. We limit only the bytes.
    [Test]
    public async Task Does_not_limit_the_frames_of_a_delivery()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachSenderAsync();

        await connection.Client.SendAsync(
        [
            Frames.Transfer(0, 0, "t", Frames.Message("m"), more: true),
            .. Enumerable.Repeat(Frames.Transfer(0, null, null, [], more: true), 1_000),
            Frames.Transfer(0, null, null, []),
        ]);

        await Assert.That((await connection.Client.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
        await Assert.That(server.Node.Texts).IsEqualTo("m");
    }

    // The specification detaches a sender that exceeds its credit with amqp:link:transfer-limit-exceeded (part 2, section 2.6.7).
    // The Python SDK gives itself 10,000 credits and does not wait for ours. Do not detach here:
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/sender.py#L143-L148
    [Test]
    public async Task Accepts_messages_beyond_the_credit()
    {
        var server = new ProtocolServer(new TestNode { Credit = 2 });
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachSenderAsync();

        await connection.Client.SendAsync(
            [.. Enumerable.Range(0, 100).Select(i => Frames.Transfer(0, (uint)i, "t", Frames.Message("m")))]);

        Disposition disposition;
        do
        {
            disposition = await connection.Client.SkipToAsync<Disposition>();
            await Assert.That(disposition.State).IsEqualTo(AmqpDescriptor.Accepted);
        }
        while (disposition.Last < 99);

        await Assert.That(server.Node.Messages.Count).IsEqualTo(100);
    }
}

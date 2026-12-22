namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>Transfers beyond the window of the session (part 2, section 2.5.6), but with the opposite result.</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/messaging/TransferIncomingWindowTest.java</remarks>
public class TransferIncomingWindowTests
{
    // transferExceedingInitialIncomingWindowEndsSession, L62, and transferExceedingFlowAdvertisedIncomingWindowEndsSession, L84.
    // The specification ends the session with amqp:session:window-violation. The Python SDK counts deliveries and not frames, so
    // it can exceed the window without knowing. Do not end the session here:
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/session.py#L315-L317
    [Test]
    public async Task Accepts_transfers_beyond_the_window()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        var begin = await connection.Client.BeginAsync();
        await connection.Client.AttachSenderAsync();
        var frame = Frames.Transfer(0, null, null, [], more: true);
        var frames = Enumerable.Repeat(frame, (int)begin.IncomingWindow + 10).SelectMany(bytes => bytes).ToArray();

        // The client reads nothing in between, so it cannot know about a new window.
        await connection.Client.SendAsync(Frames.Transfer(0, 0, "t", Frames.Message("m"), more: true));
        await connection.Client.SendRawAsync(frames);
        await connection.Client.SendAsync(Frames.Transfer(0, null, null, []));

        await Assert.That((await connection.Client.SkipToAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
        await Assert.That(server.Node.Texts).IsEqualTo("m");
        await connection.Client.CloseAsync();
    }
}

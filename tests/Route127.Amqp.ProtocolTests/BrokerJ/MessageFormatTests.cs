namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>The format of a message (part 2, section 2.7.5).</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/messaging/MessageFormatTest.java</remarks>
public class MessageFormatTests
{
    // differentMessageFormatOnSameDeliveryFails, L58. No source shows which error Azure sends.
    [Test]
    [Category("Unconfirmed")]
    public async Task Detaches_when_the_format_changes_inside_a_delivery()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachSenderAsync();

        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, "t", Frames.Message("m"), settled: true, more: true, messageFormat: 0),
            Frames.Transfer(0, null, null, Frames.Message("n"), messageFormat: 1));

        await Assert.That((await connection.Client.ExpectAsync<Detach>()).Error?.Condition).IsEqualTo("amqp:not-allowed");
        await Assert.That(server.Node.Messages).IsEmpty();
        await connection.Client.AttachSenderAsync(1);
        await connection.Client.SendAsync(Frames.Transfer(1, 1, "t", Frames.Message("next")));
        await connection.Client.ExpectAsync<Disposition>();
        await Assert.That(server.Node.Texts).IsEqualTo("next");
    }
}

namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>Messages that are not valid (part 3, section 3.2).</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/DecodeErrorTest.java</remarks>
public class DecodeErrorTests
{
    // illegalMessage, L65. The node property tests are left out, because there are no dynamic nodes.
    [Test]
    public async Task A_message_with_invalid_sections_leaves_the_link_usable()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachSenderAsync();

        // Two headers.
        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, "a", [0x00, 0x53, 0x70, 0x45, 0x00, 0x53, 0x70, 0x45], settled: true),
            Frames.Transfer(0, 1, "b", Frames.Message("valid")));

        await Assert.That((await connection.Client.ExpectAsync<Disposition>()).First).IsEqualTo(1u);
        await Assert.That(server.Node.Texts).IsEqualTo("valid");
    }
}

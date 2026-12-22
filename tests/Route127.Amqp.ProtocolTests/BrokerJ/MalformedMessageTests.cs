namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>Messages that end too early.</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/extensions/qpid/message/MalformedMessageTest.java</remarks>
public class MalformedMessageTests
{
    // malformedMessage, L62. Qpid detaches the link. Here the content of a message belongs to the endpoint, which rejects it: see
    // issue #16. The engine must pass on that answer and keep the link.
    [Test]
    public async Task A_message_that_ends_too_early_is_rejected_and_leaves_the_link_usable()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachSenderAsync();
        var message = Frames.Message("content");

        await connection.Client.SendAsync(
            Frames.Transfer(0, 0, "a", message.AsSpan(0, message.Length - 1)), Frames.Transfer(0, 1, "b", Frames.Message("valid")));

        var rejected = await connection.Client.ExpectAsync<Disposition>();
        await Assert.That((rejected.First, rejected.State, rejected.Error?.Condition)).IsEqualTo((0u, AmqpDescriptor.Rejected, "amqp:decode-error"));
        await Assert.That((await connection.Client.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
        await Assert.That(server.Node.Texts).IsEqualTo("valid");
    }
}

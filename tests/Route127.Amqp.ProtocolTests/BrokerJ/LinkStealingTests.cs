namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>Two links with one name (part 2, section 2.6.1).</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport/link/LinkStealingTest.java</remarks>
public class LinkStealingTests
{
    // subsequentAttachOnTheSameSession, L61. The upstream test is disabled, and no source shows what Azure does.
    [Test]
    [Category("Unconfirmed")]
    public async Task A_new_link_takes_the_name_of_the_old_one()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachSenderAsync(attach: Frames.AttachSender(0, "link"));

        await connection.Client.SendAsync(Frames.AttachSender(1, "link"));

        var stolen = await connection.Client.ExpectAsync<Detach>();
        await Assert.That((stolen.Handle, stolen.Closed, stolen.Error?.Condition)).IsEqualTo((0u, true, "amqp:link:stolen"));
        await Assert.That((await connection.Client.ExpectAsync<Attach>()).Handle).IsEqualTo(1u);
        await connection.Client.ExpectAsync<Flow>();
        await connection.Client.SendAsync(Frames.Detach(0), Frames.Transfer(1, 0, "t", Frames.Message("still works")));
        await Assert.That((await connection.Client.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
    }

    // subsequentAttachOnDifferentSessions, L97, is only for Broker-J. Here the names of two sessions are independent.
}

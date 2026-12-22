namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>What happens when a client tries to resume a link (part 2, section 2.6.13).</summary>
/// <remarks>
/// The tests in https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport/link/ResumeDeliveriesTest.java
/// are left out, because Service Bus does not support link recovery:
/// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-amqp-protocol-guide
/// These tests replace them. Do not implement the recovery that the specification describes.
/// </remarks>
public class ResumeDeliveriesTests
{
    // {"old": accepted}
    private static ReadOnlySpan<byte> Unsettled => [0xc1, 0x0a, 0x02, 0xa0, 0x03, 0x6f, 0x6c, 0x64, 0x00, 0x53, 0x24, 0x45];

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Ignores_the_unsettled_map(bool isReceiver)
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        await connection.Client.BeginAsync();

        await connection.Client.SendAsync(isReceiver
            ? Frames.AttachReceiver(0, unsettled: Unsettled)
            : Frames.AttachSender(0, unsettled: Unsettled));

        await Assert.That((await connection.Client.ExpectAsync<Attach>()).HasUnsettled).IsFalse();
        if (!isReceiver)
        {
            await connection.Client.ExpectAsync<Flow>();
        }

        await connection.Client.ExpectNothingElseAsync();
        await Assert.That(server.Node.Outcomes).IsEmpty();
    }

    [Test]
    public async Task Treats_a_resumed_delivery_as_a_new_one()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachSenderAsync(attach: Frames.AttachSender(0, unsettled: Unsettled));

        await connection.Client.SendAsync(Frames.Transfer(0, 0, "old", Frames.Message("again"), resume: true));

        await Assert.That((await connection.Client.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
        await Assert.That(server.Node.Texts).IsEqualTo("again");
    }
}

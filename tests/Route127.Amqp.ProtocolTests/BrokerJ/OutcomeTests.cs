namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>Outcomes (part 3, sections 3.4 and 3.5.3).</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/messaging/OutcomeTest.java</remarks>
public class OutcomeTests
{
    // modifiedOutcomeWithUndeliverableHere, L63. What happens to the message is up to the broker. Here the endpoint must get the
    // outcome, and the link must go on.
    [Test]
    public async Task Passes_on_that_a_message_cannot_be_delivered_here()
    {
        var server = new ProtocolServer();
        server.Node.Put("a", "b");
        var connection = server.Connect();
        await connection.Client.BeginAsync();
        await connection.Client.AttachReceiverAsync();
        await connection.Client.SendAsync(Frames.LinkFlow(0, credit: 1));
        await connection.Client.ExpectAsync<Transfer>();

        // modified, with delivery-failed null and undeliverable-here true
        await connection.Client.SendAsync(
            Frames.Disposition(0, state: [0x00, 0x53, 0x27, 0xc0, 0x03, 0x02, 0x40, 0x41], settled: true),
            Frames.LinkFlow(0, credit: 1, deliveryCount: 1, nextIncomingId: 2));

        await Assert.That((await connection.Client.ExpectAsync<Transfer>()).DeliveryId).IsEqualTo(1u);
        await Assert.That(server.Node.Outcomes.Single()).IsEqualTo(new ClientOutcome(0, Server.OutcomeKind.Modified, UndeliverableHere: true));
        await connection.Client.CloseAsync();
    }

    // transferMessageWithAttachSourceHavingExplicitlySetOutcomesToAccepted, L122.
    [Test]
    public async Task Accepts_a_source_that_lists_its_outcomes()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.BeginAsync();

        // A source in which only the tenth field, outcomes, is set.
        byte[] source =
        [
            0x00, 0x53, 0x28, 0xc0, 0x1e, 0x0a, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0x40, 0xa3, 0x12, .. "amqp:accepted:list"u8,
        ];
        await connection.Client.AttachSenderAsync(attach: Frames.AttachSender(0, source: source));
        await connection.Client.SendAsync(Frames.Transfer(0, 0, "t", Frames.Message("m")));

        await Assert.That(await connection.Client.ExpectAsync<Disposition>())
            .IsEqualTo(new Disposition(IsReceiver: true, 0, 0, Settled: true, AmqpDescriptor.Accepted, null));
    }
}

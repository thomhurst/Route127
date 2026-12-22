namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>The attach frame (part 2, sections 2.6.3 and 2.7.3).</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport/link/AttachTest.java</remarks>
public class AttachTests
{
    // emptyAttach, L57.
    [Test]
    public async Task Refuses_an_attach_without_its_mandatory_fields()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.BeginAsync();

        await connection.Client.SendAsync(Frames.Raw([0x00, 0x53, 0x12, 0x45]));

        await connection.Client.ExpectCloseAsync("amqp:decode-error");
    }

    // successfulAttachAsSender, L84.
    [Test]
    public async Task Attaches_a_client_that_sends()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.BeginAsync();

        var (attach, flow) = await connection.Client.AttachSenderAsync(attach: Frames.AttachSender(3, "link", source: Frames.Source("client")));

        await Assert.That((attach.Name, attach.IsReceiver, attach.HasSource, attach.HasTarget)).IsEqualTo(("link", true, true, true));
        await Assert.That(flow.Handle).IsEqualTo(attach.Handle);
        await Assert.That(flow.LinkCredit).IsEqualTo(100u);
    }

    // successfulAttachAsReceiver, L109.
    [Test]
    public async Task Attaches_a_client_that_receives()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.BeginAsync();

        var attach = await connection.Client.AttachReceiverAsync(attach: Frames.AttachReceiver(3, "link", target: Frames.Target("client")));

        await Assert.That((attach.Name, attach.IsReceiver, attach.HasSource, attach.HasTarget)).IsEqualTo(("link", false, true, true));
        await Assert.That(attach.InitialDeliveryCount).IsEqualTo(0u);
    }

    // attachReceiverWithNullTarget, L135, and attachSenderWithNullSource, L176, but the opposite result. Those tests are only for
    // Broker-J. That end belongs to the client, and we do not use it, so we accept the link. The answer has a terminus on both
    // sides, because the Python SDK detaches when one of them is null:
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/link.py#L173-L176
    [Test]
    [Category("Unconfirmed")]
    public async Task Accepts_a_link_without_a_terminus_on_the_side_of_the_client()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.BeginAsync();

        var receiver = await connection.Client.AttachReceiverAsync(1);
        var (sender, _) = await connection.Client.AttachSenderAsync(2);

        await Assert.That((receiver.HasSource, receiver.HasTarget)).IsEqualTo((true, true));
        await Assert.That((sender.HasSource, sender.HasTarget)).IsEqualTo((true, true));
        await connection.Client.ExpectNothingElseAsync();
    }
}

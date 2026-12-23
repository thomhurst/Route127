namespace Route127.Amqp.ProtocolTests.Smoke;

/// <summary>The same client over TCP, where frames are split and joined by the network.</summary>
/// <remarks>
/// The engine runs in this process, so these tests need no Docker. <c>RawProtocolTests</c> in <c>Route127.Azure.Conformance</c> runs
/// the same scenarios against the container.
/// </remarks>
public class TcpSmokeTests
{
    [Test]
    public async Task Opens_and_closes_with_SASL()
    {
        await using var server = new TcpServer();
        var client = await server.ConnectAsync();

        await client.SendRawAsync(Frames.SaslHeader);
        await client.ExpectBytesAsync(Frames.SaslHeader);
        await client.ExpectAsync<Mechanisms>();
        await client.SendAsync(Frames.SaslInit("PLAIN", "\0user\0key"));
        await client.ExpectAsync<Outcome>();
        await client.BeginAsync();
        await client.CloseAsync();
    }

    [Test]
    public async Task Sends_a_message()
    {
        await using var server = new TcpServer();
        var client = await server.ConnectAsync();
        await client.BeginAsync();
        await client.AttachSenderAsync();

        await client.SendAsync(Frames.Transfer(0, 0, "t", Frames.Message("over TCP")));

        await Assert.That((await client.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
        await Assert.That(server.Node.Texts).IsEqualTo("over TCP");
        await client.CloseAsync();
    }

    [Test]
    public async Task Receives_a_message_of_several_frames()
    {
        await using var server = new TcpServer();
        var message = Frames.Message(new byte[300_000]);
        server.Node.Put(message);
        var client = await server.ConnectAsync();
        await client.BeginAsync();
        await client.AttachReceiverAsync();

        await client.SendAsync(Frames.LinkFlow(0, credit: 1));

        var length = 0;
        Transfer transfer;
        do
        {
            transfer = await client.ExpectAsync<Transfer>();
            length += transfer.Payload.Length;
        }
        while (transfer.More);

        await Assert.That(length).IsEqualTo(message.Length);
        await client.SendAsync(Frames.Disposition(0, state: AmqpAccepted.Encoded));
        await Assert.That((await client.ExpectAsync<Disposition>()).Settled).IsTrue();
        await client.CloseAsync();
    }

    [Test]
    public async Task Closes_the_socket_for_an_unknown_header()
    {
        await using var server = new TcpServer();
        var client = await server.ConnectAsync();

        await client.SendRawAsync("GET / HT"u8.ToArray());

        await client.ExpectBytesAsync(Frames.SaslHeader);
        await client.ExpectClosedTransportAsync();
    }

    [Test]
    public async Task A_client_that_vanishes_inside_a_frame_does_not_disturb_another()
    {
        await using var server = new TcpServer();
        var healthy = await server.ConnectAsync();
        await healthy.BeginAsync();
        var client = await server.ConnectAsync();
        await client.BeginAsync();

        await client.SendRawAsync(Frames.AttachSender(0).AsMemory(0, 20));
        server.CutLastClient();

        await healthy.ExpectNothingElseAsync();
        await healthy.CloseAsync();
    }
}

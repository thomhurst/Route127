using System.Net.Sockets;
using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.ProtocolTests.Smoke;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.Protocol;

/// <summary>
/// Raw frames against the container, so that they also pass through Kestrel, the detection of the protocol and the Native AOT
/// server. The scenarios are those of <c>TcpSmokeTests</c> in <c>Route127.Amqp.ProtocolTests</c>, which has the detailed tests.
/// </summary>
/// <remarks>
/// The AMQP 1.0 specification gives the expected frames:
/// https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-transport-v1.0-os.html and
/// https://docs.oasis-open.org/amqp/core/v1.0/os/amqp-core-security-v1.0-os.html
/// </remarks>
[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class RawProtocolTests(Route127Session broker) : IDisposable
{
    // No other client announces this idle timeout, so it finds the connection in the log of the server. The SDK clients
    // announce 30 seconds and a few milliseconds.
    private const uint VanishingIdleTimeout = 45_124;

    private readonly List<TcpTransport> _transports = [];

    [Test]
    public async Task Opens_and_closes_with_SASL(CancellationToken ct)
    {
        var client = await ConnectAsync(ct);

        await client.SendRawAsync(Frames.SaslHeader);
        await client.ExpectBytesAsync(Frames.SaslHeader);
        await Assert.That((await client.ExpectAsync<Mechanisms>()).Names).Contains("PLAIN");
        await client.SendAsync(Frames.SaslInit("PLAIN", "\0user\0key"));
        await Assert.That((await client.ExpectAsync<Outcome>()).ResultCode).IsEqualTo((byte)0);
        await client.BeginAsync();
        await client.CloseAsync();
    }

    [Test]
    public async Task Sends_a_message(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        var client = await ConnectAsync(ct);
        await client.BeginAsync();
        await client.AttachSenderAsync(attach: Frames.AttachSender(0, address: scope["queue"]));

        await client.SendAsync(Frames.Transfer(0, 0, "t", Frames.Message("raw")));

        await Assert.That((await client.ExpectAsync<Disposition>()).State).IsEqualTo(AmqpDescriptor.Accepted);
        await client.CloseAsync();
        await using var sdk = broker.CreateClient();
        await using var receiver = sdk.CreateReceiver(scope["queue"]);
        await Assert.That((await receiver.ReceiveMessageAsync(cancellationToken: ct)).Body.ToString()).IsEqualTo("raw");
    }

    [Test]
    public async Task Receives_a_message_of_several_frames(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        // Larger than a frame of the client, and smaller than the limit of 256 KB for a message. The length of the pattern is
        // a prime number, so a frame that is lost, repeated or moved changes the bytes.
        var body = new byte[200_000];
        for (var i = 0; i < body.Length; i++)
        {
            body[i] = (byte)(i % 251);
        }

        await using var sdk = broker.CreateClient();
        await using var sender = sdk.CreateSender(scope["queue"]);
        await sender.SendMessageAsync(new(body), ct);
        var client = await ConnectAsync(ct);
        await client.BeginAsync();
        await client.AttachReceiverAsync(attach: Frames.AttachReceiver(0, address: scope["queue"]));

        await client.SendAsync(Frames.LinkFlow(0, credit: 1));

        var frames = 0;
        var received = new List<byte>();
        Transfer transfer;
        do
        {
            transfer = await client.ExpectAsync<Transfer>();
            frames++;
            received.AddRange(transfer.Payload);
        }
        while (transfer.More);

        await Assert.That(frames).IsGreaterThan(1);
        // The broker puts its own sections before the body.
        await Assert.That(received.ToArray().AsSpan().EndsWith(Frames.Message(body))).IsTrue();
        await client.SendAsync(Frames.Disposition(0, state: AmqpAccepted.Encoded));
        await Assert.That((await client.ExpectAsync<Disposition>()).Settled).IsTrue();
        await client.CloseAsync();
    }

    // The detection of the protocol passes this on, because it starts with "AMQP". The engine refuses the protocol id.
    [Test]
    public async Task Answers_an_unknown_AMQP_header_and_closes_the_socket(CancellationToken ct)
    {
        var client = await ConnectAsync(ct);

        await client.SendRawAsync("AMQP\x01\x01\x00\x00"u8.ToArray());

        await client.ExpectBytesAsync(Frames.SaslHeader);
        await client.ExpectClosedTransportAsync();
    }

    // The port also serves HTTP, so the server cannot answer before it knows the protocol. A letter would select HTTP.
    [Test]
    public async Task Closes_the_socket_for_bytes_that_are_neither_AMQP_nor_HTTP(CancellationToken ct)
    {
        var client = await ConnectAsync(ct);

        // The first byte is enough to decide.
        await client.SendRawAsync(new byte[] { 0 });

        await client.ExpectClosedTransportAsync();
    }

    [Test]
    public async Task A_client_that_vanishes_inside_a_frame_does_not_disturb_another(CancellationToken ct)
    {
        var start = DateTimeOffset.UtcNow;
        var healthy = await ConnectAsync(ct);
        await healthy.BeginAsync();
        var client = await ConnectAsync(ct);
        await client.BeginAsync(Frames.Open(idleTimeOut: VanishingIdleTimeout));

        await client.SendRawAsync(Frames.AttachSender(0).AsMemory(0, 20));
        _transports[^1].Dispose();

        // Otherwise the check of the healthy client could run before the server has noticed.
        await Eventually.AssertAsync(
            async token => (await broker.ReadConnectionsAsync(start, token)).Where(connection => connection.IdleTimeout == VanishingIdleTimeout).ToList(),
            connections => connections is [{ IsHeld: false }],
            TimeSpan.FromSeconds(30),
            ct);
        await healthy.ExpectNothingElseAsync();
        await healthy.CloseAsync();
    }

    public void Dispose()
    {
        foreach (var transport in _transports)
        {
            transport.Dispose();
        }
    }

    private async Task<ProtocolClient> ConnectAsync(CancellationToken cancellationToken)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        try
        {
            await socket.ConnectAsync(broker.AmqpEndPoint, cancellationToken);
        }
        catch
        {
            socket.Dispose();
            throw;
        }

        var transport = new TcpTransport(socket);
        _transports.Add(transport);
        return new ProtocolClient(transport);
    }
}

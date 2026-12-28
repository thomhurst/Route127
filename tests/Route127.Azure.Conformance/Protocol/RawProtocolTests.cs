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
[Timeout(HangingTest.Limit)]
public sealed class RawProtocolTests(Route127Session broker) : IDisposable
{
    // No other client announces this idle timeout, so it finds the connection in the log of the server. The SDK clients
    // announce 30 seconds and a few milliseconds.
    private const uint VanishingIdleTimeout = 45_124;

    private readonly List<TcpTransport> _transports = [];

    [Test]
    public async Task Opens_and_closes_with_SASL(CancellationToken ct)
    {
        var client = await ConnectAsync(Frames.SaslHeader, ct);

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
        var client = await BeginAsync(ct);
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
        var client = await BeginAsync(ct);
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

    // Raw frames, because the SDK checks the size itself and never sends such a message. MessageSizeTests in Route127.Azure.Tests
    // checks the exact limit. The condition is the one that the SDK turns into MessageSizeExceeded:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpExceptionHelper.cs
    [Test]
    public async Task Refuses_a_message_above_the_limit_of_its_queue_and_keeps_the_link(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        var client = await BeginAsync(ct);
        var (attach, _) = await client.AttachSenderAsync(attach: Frames.AttachSender(0, address: scope["queue"]));
        var message = Frames.Message(new byte[(int)attach.MaxMessageSize!.Value]);
        var half = message.Length / 2;

        await client.SendAsync(
            Frames.Transfer(0, 0, "large", message.AsSpan(0, half), more: true), Frames.Transfer(0, null, null, message.AsSpan(half)));
        var refused = await client.ExpectAsync<Disposition>();
        await client.SendAsync(Frames.Transfer(0, 1, "small", Frames.Message("raw")));
        var accepted = await client.ExpectAsync<Disposition>();

        await Assert.That((refused.First, refused.Error?.Condition)).IsEqualTo((0u, "amqp:link:message-size-exceeded"));
        await Assert.That((accepted.First, accepted.State)).IsEqualTo((1u, AmqpDescriptor.Accepted));
        await client.CloseAsync();
    }

    // The detection of the protocol passes this on, because it starts with "AMQP". The engine refuses the protocol id.
    [Test]
    public async Task Answers_an_unknown_AMQP_header_and_closes_the_socket(CancellationToken ct)
    {
        var client = await ConnectAsync("AMQP\x01\x01\x00\x00"u8.ToArray(), ct);

        await client.ExpectBytesAsync(Frames.SaslHeader);
        await client.ExpectClosedTransportAsync();
    }

    // The port also serves HTTP, so the server cannot answer before it knows the protocol. A letter would select HTTP.
    [Test]
    public async Task Closes_the_socket_for_bytes_that_are_neither_AMQP_nor_HTTP(CancellationToken ct)
    {
        // The server also closes a connection whose first byte is late, which would not show that it refuses this one.
        await FirstBytes.RetryLateAsync(
            async () =>
            {
                using var transport = await TcpTransport.ConnectAsync(broker.AmqpEndPoint, ct);
                var client = transport.CreateClient();

                // The first byte is enough to decide.
                await client.SendRawAsync(new byte[] { 0 });

                await client.ExpectClosedTransportAsync();
                return true;
            },
            closed => closed,
            ct);
    }

    [Test]
    public async Task A_client_that_vanishes_inside_a_frame_does_not_disturb_another(CancellationToken ct)
    {
        var start = DateTimeOffset.UtcNow;
        var healthy = await BeginAsync(ct);
        var client = await BeginAsync(ct, Frames.Open(idleTimeOut: VanishingIdleTimeout));

        await client.SendRawAsync(Frames.AttachSender(0).AsMemory(0, 20));
        _transports[^1].Dispose();

        // Otherwise the check of the healthy client could run before the server has noticed.
        var vanished = await Eventually.AssertAsync(
            async token => (await broker.ReadConnectionsAsync(start, token)).Where(connection => connection.IdleTimeout == VanishingIdleTimeout).ToList(),
            connections => connections is [{ IsHeld: false }],
            ct);
        await Assert.That(vanished[0].WasSilent).IsFalse().Because("the server must notice the end of the connection");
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

    /// <summary>Opens AMQP without SASL, and a session on channel 0.</summary>
    private async Task<ProtocolClient> BeginAsync(CancellationToken cancellationToken, byte[]? open = null)
    {
        var client = await ConnectAsync([.. Frames.AmqpHeader, .. open ?? Frames.Open()], cancellationToken);
        await client.BeginAfterOpenAsync();
        return client;
    }

    /// <summary>Connects and sends the first bytes. The answer is still unread.</summary>
    private async Task<ProtocolClient> ConnectAsync(byte[] firstBytes, CancellationToken cancellationToken)
    {
        var transport = await FirstBytes.ConnectAsync(broker.AmqpEndPoint, firstBytes, cancellationToken);
        _transports.Add(transport);
        return transport.CreateClient();
    }
}

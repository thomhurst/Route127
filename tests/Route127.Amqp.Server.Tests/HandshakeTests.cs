using System.Text;

namespace Route127.Amqp.Server.Tests;

/// <summary>
/// Replays how each Azure SDK connects, with the values that its source shows. The connection values are in issue #8.
/// </summary>
public class HandshakeTests
{
    /// <param name="Name">The SDK.</param>
    /// <param name="Mechanism">The SASL mechanism.</param>
    /// <param name="Response">The initial response, or null.</param>
    /// <param name="Open">The open frame.</param>
    /// <param name="Begin">The begin frame.</param>
    /// <param name="Channel">The channel of the first session.</param>
    public sealed record Sdk(string Name, string Mechanism, string? Response, byte[] Open, byte[] Begin, ushort Channel)
    {
        public override string ToString() => Name;
    }

    public static IEnumerable<Func<Sdk>> Sdks() =>
    [
        // https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/AmqpSessionSettings.cs#L20-L22
        () => new(".NET", "MSSBCBS", null, Frames.Open(65_536, 8191, 30_000, "host"), Frames.Begin(1, 1, 5000, 5000, 262_143), 1),

        // https://github.com/apache/qpid-proton-j/blob/1e7b64b466164f9a4afdef33d5009f87f6a25389/proton-j/src/main/java/org/apache/qpid/proton/engine/impl/TransportSession.java#L57-L59
        () => new("Java", "ANONYMOUS", null, Frames.Open(65_536, 65_535, 30_000, "host"), Frames.Begin(0, 1, int.MaxValue, int.MaxValue, 65_535), 0),
        () => new("Java on WebSockets", "ANONYMOUS", null, Frames.Open(4096, 65_535, 30_000, "host"), Frames.Begin(0, 1, int.MaxValue, int.MaxValue, 65_535), 0),

        // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/constants.py#L64-L65
        () => new("Python", "ANONYMOUS", "", Frames.Open(1_048_576, 65_535, null, "host"), Frames.Begin(1, 0, 65_536, 65_536), 1),

        // https://github.com/amqp/rhea/blob/b1e7df669aebc791b403c60df79790b4427aa5a3/lib/sasl.js#L102-L107
        () => new("JavaScript", "ANONYMOUS", "\0anonymous", Frames.Open(uint.MaxValue, 65_535, 60_000, "host"), Frames.Begin(0, 0, 2048, uint.MaxValue), 0),

        // https://github.com/Azure/go-amqp/blob/99c560aeb8f6de0796d00a32490ee551bee22dfd/session.go#L19
        () => new("Go", "ANONYMOUS", "anonymous", Frames.Open(65_536, 65_535, 30_000, "host"), Frames.Begin(0, 0, 5000, 5000), 0),
    ];

    [Test]
    [MethodDataSource(nameof(Sdks))]
    public async Task Reaches_an_open_session_step_by_step(Sdk sdk)
    {
        var connection = new TestConnection();

        await connection.SendAsync(Frames.SaslHeader);
        await connection.Received.ReadBytesAsync(8);
        await connection.Received.ReadAsync(AmqpDescriptor.SaslMechanisms);
        await connection.SendAsync(Init(sdk));
        await connection.Received.ReadAsync(AmqpDescriptor.SaslOutcome);
        await connection.SendAsync(Frames.AmqpHeader, sdk.Open);
        await connection.Received.ReadBytesAsync(8);
        await connection.Received.ReadAsync(AmqpDescriptor.Open);
        await connection.SendAsync(sdk.Begin);

        await Assert.That((await connection.Received.ReadAsync(AmqpDescriptor.Begin)).Begin().RemoteChannel).IsEqualTo(sdk.Channel);
    }

    // Same scenario as saslSuccessfulAuthenticationWithPipelinedFrames in
    // https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport/security/sasl/SaslTest.java#L110
    [Test]
    [MethodDataSource(nameof(Sdks))]
    public async Task Accepts_everything_in_one_buffer(Sdk sdk)
    {
        var connection = new TestConnection();

        await connection.SendAsync(Everything(sdk));

        await ExpectEverythingAsync(connection, sdk);
    }

    [Test]
    [MethodDataSource(nameof(Sdks))]
    public async Task Accepts_everything_one_byte_at_a_time(Sdk sdk)
    {
        // Segments of a few bytes, so that every header and body is also split across segments.
        var connection = new TestConnection(pipeOptions: new(minimumSegmentSize: 1, pool: new TinyMemoryPool()));

        foreach (var value in Everything(sdk).SelectMany(part => part))
        {
            await connection.SendAsync([value]);
        }

        await ExpectEverythingAsync(connection, sdk);
    }

    private static byte[] Init(Sdk sdk) => Frames.SaslInit(sdk.Mechanism, sdk.Response is null ? null : Encoding.ASCII.GetBytes(sdk.Response), "host");

    private static byte[][] Everything(Sdk sdk) =>
        [Frames.SaslHeader, Init(sdk), Frames.AmqpHeader, sdk.Open, sdk.Begin, Frames.Attach(0, isReceiver: true, channel: sdk.Channel)];

    private static async Task ExpectEverythingAsync(TestConnection connection, Sdk sdk)
    {
        await Assert.That(Convert.ToHexString(await connection.Received.ReadBytesAsync(8))).IsEqualTo(Convert.ToHexString(Frames.SaslHeader));
        await connection.Received.ReadAsync(AmqpDescriptor.SaslMechanisms);
        await connection.Received.ReadAsync(AmqpDescriptor.SaslOutcome);
        await Assert.That(Convert.ToHexString(await connection.Received.ReadBytesAsync(8))).IsEqualTo(Convert.ToHexString(Frames.AmqpHeader));
        await connection.Received.ReadAsync(AmqpDescriptor.Open);
        await Assert.That((await connection.Received.ReadAsync(AmqpDescriptor.Begin)).Begin().RemoteChannel).IsEqualTo(sdk.Channel);
        await connection.Received.ReadAsync(AmqpDescriptor.Attach);
        await connection.Received.ReadAsync(AmqpDescriptor.Detach);
    }

    /// <summary>Gives blocks of the size that was asked for, or 3 bytes. The shared pool gives at least 4096.</summary>
    private sealed class TinyMemoryPool : System.Buffers.MemoryPool<byte>
    {
        public override int MaxBufferSize => int.MaxValue;

        public override System.Buffers.IMemoryOwner<byte> Rent(int minBufferSize = -1) => new Owner(Math.Max(minBufferSize, 3));

        protected override void Dispose(bool disposing)
        {
        }

        private sealed class Owner(int size) : System.Buffers.IMemoryOwner<byte>
        {
            public Memory<byte> Memory { get; } = new byte[size];

            public void Dispose()
            {
            }
        }
    }
}

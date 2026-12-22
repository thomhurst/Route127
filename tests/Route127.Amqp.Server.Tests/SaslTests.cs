using System.Text;
using Microsoft.Extensions.Logging;

namespace Route127.Amqp.Server.Tests;

/// <summary>Protocol headers and the SASL exchange.</summary>
/// <remarks>
/// In the comments, Qpid is https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport
/// </remarks>
public class SaslTests
{
    // Same scenario as successfulHeaderExchange in Qpid/ProtocolHeaderTest.java#L42.
    [Test]
    public async Task Repeats_the_AMQP_header_of_a_client_without_SASL()
    {
        var connection = new TestConnection();

        await connection.SendAsync(Frames.AmqpHeader);

        await Assert.That(Convert.ToHexString(await connection.Received.ReadBytesAsync(8))).IsEqualTo(Convert.ToHexString(Frames.AmqpHeader));
    }

    // Same scenario as saslSuccessfulAuthentication in Qpid/security/sasl/SaslTest.java#L75.
    [Test]
    [Arguments("MSSBCBS", null)]
    [Arguments("ANONYMOUS", "")]
    [Arguments("ANONYMOUS", "anonymous")]
    [Arguments("PLAIN", "\0any user\0any password")]
    public async Task Accepts_each_mechanism_with_any_response(string mechanism, string? response)
    {
        var connection = new TestConnection();

        await connection.SendAsync(Frames.SaslHeader);
        await Assert.That(Convert.ToHexString(await connection.Received.ReadBytesAsync(8))).IsEqualTo(Convert.ToHexString(Frames.SaslHeader));
        var mechanisms = await connection.Received.ReadAsync(AmqpDescriptor.SaslMechanisms);
        await connection.SendAsync(Frames.SaslInit(mechanism, response is null ? null : Encoding.ASCII.GetBytes(response), "any-host:5672"));
        var outcome = await connection.Received.ReadAsync(AmqpDescriptor.SaslOutcome);
        await connection.SendAsync(Frames.AmqpHeader);

        await Assert.That(mechanisms.Type).IsEqualTo(FrameType.Sasl);
        await Assert.That(ReadMechanisms(mechanisms)).IsEqualTo("array: MSSBCBS ANONYMOUS PLAIN");
        await Assert.That(outcome.Type).IsEqualTo(FrameType.Sasl);
        await Assert.That(ReadOutcome(outcome)).IsEqualTo((0, false));
        await Assert.That(Convert.ToHexString(await connection.Received.ReadBytesAsync(8))).IsEqualTo(Convert.ToHexString(Frames.AmqpHeader));
    }

    // Same scenario as unsupportedSaslMechanism in Qpid/security/sasl/SaslTest.java#L217 and ContainerHostSaslUnknownTest in
    // https://github.com/Azure/amqpnetlite/blob/ce7890743859d5d6a414ef83fe3979014ccb7737/test/Common/ContainerHostTests.cs#L1039.
    [Test]
    public async Task Refuses_an_unknown_mechanism_and_closes_the_transport()
    {
        var connection = new TestConnection();

        await connection.SendAsync(Frames.SaslHeader, Frames.SaslInit("NOT-A-MECHANISM"));

        await connection.Received.ReadBytesAsync(8);
        await connection.Received.ReadAsync(AmqpDescriptor.SaslMechanisms);
        var outcome = await connection.Received.ReadAsync(AmqpDescriptor.SaslOutcome);
        await Assert.That(ReadOutcome(outcome)).IsEqualTo((1, false));
        await Assert.That(await connection.Received.ReadToEndAsync()).IsEqualTo(0);
        await connection.WaitForCompletionAsync();
    }

    public static IEnumerable<Func<(string Name, byte[] Header)>> UnsupportedHeaders() =>
    [
        () => ("TLS", "AMQP\x02\x01\x00\x00"u8.ToArray()),
        () => ("AMQP 0-9-1", "AMQP\x00\x00\x09\x01"u8.ToArray()),
        () => ("HTTP", "GET / HT"u8.ToArray()),
    ];

    [Test]
    [MethodDataSource(nameof(UnsupportedHeaders))]
    public async Task Answers_an_unsupported_header_with_the_SASL_header_and_closes_the_transport(string name, byte[] header)
    {
        var connection = new TestConnection();

        await connection.SendAsync(header);

        await Assert.That(Convert.ToHexString(await connection.Received.ReadBytesAsync(8))).IsEqualTo(Convert.ToHexString(Frames.SaslHeader)).Because(name);
        await Assert.That(await connection.Received.ReadToEndAsync()).IsEqualTo(0);
        await connection.WaitForCompletionAsync();
    }

    public static IEnumerable<Func<(string Name, byte[] Frame)>> InvalidSaslFrames() =>
    [
        // Same scenario as authenticationBypassDisallowed in Qpid/security/sasl/SaslTest.java.
        () => ("an open frame before SASL has finished", Frames.Open()),
        () => ("a response that nobody asked for", Frames.Encode(new SaslResponse { Response = "r"u8 }, type: FrameType.Sasl)),
        () => ("a frame that only a server sends", Frames.Encode(new SaslOutcome(), type: FrameType.Sasl)),
        () => ("a body that is not AMQP", Frames.Raw([1, 2, 3], type: 1)),
        () => ("an empty frame", Frames.Raw([], type: 1)),
        () => ("a frame size below 8", Frames.Raw([], type: 1, size: 7)),
        () => ("an unknown frame type", Frames.Raw([], type: 2)),
        // Part 5, section 5.3.1 limits SASL frames to 512 bytes. Only the header is sent, so the server does not wait for the rest.
        () => ("a frame above 512 bytes", Frames.Raw([], type: 1, size: 513)),
    ];

    [Test]
    [MethodDataSource(nameof(InvalidSaslFrames))]
    public async Task Closes_the_transport_for_an_invalid_frame_during_SASL(string name, byte[] frame)
    {
        var connection = new TestConnection();

        await connection.SendAsync(Frames.SaslHeader, frame);

        await connection.Received.ReadBytesAsync(8);
        await connection.Received.ReadAsync(AmqpDescriptor.SaslMechanisms);
        await Assert.That(await connection.Received.ReadToEndAsync()).IsEqualTo(0).Because(name);
        await connection.WaitForCompletionAsync();
    }

    [Test]
    public async Task Accepts_a_SASL_frame_of_the_maximum_size()
    {
        var connection = new TestConnection();
        var init = Frames.SaslInit("PLAIN", new byte[512 - Frames.SaslInit("PLAIN", new byte[300]).Length + 300]);

        await connection.SendAsync(Frames.SaslHeader, init);

        await Assert.That(init.Length).IsEqualTo(512);
        await connection.Received.ReadBytesAsync(8);
        await connection.Received.ReadAsync(AmqpDescriptor.SaslMechanisms);
        await Assert.That(ReadOutcome(await connection.Received.ReadAsync(AmqpDescriptor.SaslOutcome))).IsEqualTo((0, false));
    }

    [Test]
    public async Task Never_logs_the_initial_response()
    {
        var logger = new RecordingLogger();
        var connection = new TestConnection(logger: logger);

        await connection.SendAsync(
            Frames.SaslHeader, Frames.SaslInit("PLAIN", "\0user\0secret-key"u8.ToArray()), Frames.AmqpHeader, Frames.Open(), Frames.Close());
        await connection.WaitForCompletionAsync();

        await Assert.That(logger.Messages).IsNotEmpty();
        await Assert.That(logger.Messages.Where(message => message.Contains("secret-key", StringComparison.Ordinal))).IsEmpty();
    }

    private static string ReadMechanisms(ReceivedFrame frame)
    {
        var encoded = SaslMechanisms.Decode(frame.Body).Mechanisms;
        var text = new StringBuilder(new AmqpReader(encoded).PeekType() == AmqpType.Array ? "array:" : "other:");
        foreach (var mechanism in new AmqpSymbolReader(encoded))
        {
            text.Append(' ').Append(Encoding.ASCII.GetString(mechanism));
        }

        return text.ToString();
    }

    private static (int Code, bool HasData) ReadOutcome(ReceivedFrame frame)
    {
        var outcome = SaslOutcome.Decode(frame.Body);
        return (outcome.Code, outcome.AdditionalData.HasValue);
    }

    private sealed class RecordingLogger : ILogger
    {
        public System.Collections.Concurrent.ConcurrentQueue<string> Messages { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Messages.Enqueue(formatter(state, exception) + exception);
    }
}

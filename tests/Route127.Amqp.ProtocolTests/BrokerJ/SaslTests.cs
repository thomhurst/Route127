namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>The SASL exchange (part 5, section 5.3).</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport/security/sasl/SaslTest.java</remarks>
public class SaslTests
{
    // saslSuccessfulAuthentication, L75, and saslUnsuccessfulAuthentication, L187. Every login is accepted.
    [Test]
    public async Task Accepts_any_password()
    {
        var connection = new ProtocolServer().Connect();
        await StartAsync(connection);

        await connection.Client.SendAsync(Frames.SaslInit("PLAIN", "\0nobody\0wrong"));

        await Assert.That((await connection.Client.ExpectAsync<Outcome>()).ResultCode).IsEqualTo((byte)0);
        await connection.Client.SendHeaderAsync();
        await connection.Client.ExpectBytesAsync(Frames.AmqpHeader);
    }

    // saslSuccessfulAuthenticationWithPipelinedFrames, L110.
    [Test]
    public async Task Accepts_everything_in_one_write()
    {
        var connection = new ProtocolServer().Connect();

        await connection.Client.SendAsync(
            Frames.SaslHeader, Frames.SaslInit("ANONYMOUS"), Frames.AmqpHeader, Frames.Open(), Frames.Begin(), Frames.Close());

        await connection.Client.ExpectBytesAsync(Frames.SaslHeader);
        await connection.Client.ExpectAsync<Mechanisms>();
        await Assert.That((await connection.Client.ExpectAsync<Outcome>()).ResultCode).IsEqualTo((byte)0);
        await connection.Client.ExpectBytesAsync(Frames.AmqpHeader);
        await connection.Client.ExpectAsync<Open>();
        await connection.Client.ExpectAsync<Begin>();
        await Assert.That((await connection.Client.ExpectAsync<Close>()).Error).IsNull();
        await connection.Client.ExpectClosedTransportAsync();
    }

    // unsupportedSaslMechanism, L217.
    [Test]
    public async Task Refuses_an_unknown_mechanism_and_closes_the_transport()
    {
        var connection = new ProtocolServer().Connect();
        var mechanisms = await StartAsync(connection);

        await connection.Client.SendAsync(Frames.SaslInit("NOT-A-MECHANISM"));

        await Assert.That(mechanisms.Names).DoesNotContain("NOT-A-MECHANISM");
        await Assert.That((await connection.Client.ExpectAsync<Outcome>()).ResultCode).IsEqualTo((byte)1);
        await connection.Client.ExpectClosedTransportAsync();
    }

    public static IEnumerable<Func<(string Name, byte[] Frame)>> InvalidFrames() =>
    [
        // clientSendsSaslMechanisms, L262.
        () => ("mechanisms", Frames.Raw([0x00, 0x53, 0x40, 0xc0, 0x08, 0x01, 0xa3, 0x05, .. "PLAIN"u8], type: Frames.Sasl)),
        // clientSendsSaslChallenge, L281.
        () => ("a challenge", Frames.Raw([0x00, 0x53, 0x42, 0xc0, 0x04, 0x01, 0xa0, 0x01, 0x00], type: Frames.Sasl)),
        // clientSendsSaslOutcome, L300.
        () => ("an outcome", Frames.Raw([0x00, 0x53, 0x44, 0xc0, 0x03, 0x01, 0x50, 0x00], type: Frames.Sasl)),
        // emptyFramesDisallowed, L319.
        () => ("an empty frame", Frames.Raw([], type: Frames.Sasl)),
    ];

    [Test]
    [MethodDataSource(nameof(InvalidFrames))]
    public async Task Closes_the_transport_for_a_frame_that_a_client_must_not_send(string name, byte[] frame)
    {
        var connection = new ProtocolServer().Connect();
        await StartAsync(connection);

        await connection.Client.SendAsync(frame);

        await connection.Client.ExpectClosedTransportAsync();
        await connection.WaitForEndAsync();
    }

    private static async Task<Mechanisms> StartAsync(ServerConnection connection)
    {
        await connection.Client.SendRawAsync(Frames.SaslHeader);
        await connection.Client.ExpectBytesAsync(Frames.SaslHeader);
        return await connection.Client.ExpectAsync<Mechanisms>();
    }
}

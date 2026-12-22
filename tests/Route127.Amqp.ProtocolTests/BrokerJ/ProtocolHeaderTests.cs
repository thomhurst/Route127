namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>The exchange of protocol headers (part 2, section 2.2).</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport/ProtocolHeaderTest.java</remarks>
public class ProtocolHeaderTests
{
    // successfulHeaderExchange, L42. No source shows whether Azure accepts a client without SASL.
    [Test]
    [Category("Unconfirmed")]
    public async Task Repeats_the_header_of_a_client_without_SASL()
    {
        var connection = new ProtocolServer().Connect();

        await connection.Client.SendHeaderAsync();

        await connection.Client.ExpectBytesAsync(Frames.AmqpHeader);
    }

    // unacceptableProtocolIdSent_SaslAcceptable, L60.
    [Test]
    public async Task Answers_an_unknown_protocol_id_with_the_SASL_header_and_closes_the_transport()
    {
        var connection = new ProtocolServer().Connect();

        await connection.Client.SendRawAsync("AMQP\x01\x01\x00\x00"u8.ToArray());

        await connection.Client.ExpectBytesAsync(Frames.SaslHeader);
        await connection.Client.ExpectClosedTransportAsync();
        await connection.WaitForEndAsync();
    }
}

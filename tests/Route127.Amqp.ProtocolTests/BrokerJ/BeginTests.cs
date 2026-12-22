namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>The begin frame (part 2, sections 2.5.1 and 2.7.2).</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport/session/BeginTest.java</remarks>
public class BeginTests
{
    // emptyBegin, L55.
    [Test]
    public async Task Refuses_a_begin_without_its_mandatory_fields()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.OpenAsync();

        await connection.Client.SendAsync(Frames.Raw([0x00, 0x53, 0x11, 0x45]));

        await connection.Client.ExpectCloseAsync("amqp:decode-error");
    }

    // successfulBegin, L80.
    [Test]
    public async Task Answers_a_begin_with_the_channel_of_the_client()
    {
        var connection = new ProtocolServer().Connect();
        await connection.Client.OpenAsync();

        await connection.Client.SendAsync(Frames.Begin(channel: 37));

        var begin = await connection.Client.ExpectAsync<Begin>();
        await Assert.That(begin.RemoteChannel).IsEqualTo((ushort)37);
        await Assert.That(begin.IncomingWindow).IsGreaterThan(0u);
        await connection.Client.CloseAsync();
    }

    // channelMax, L106. No source shows which error Azure sends.
    [Test]
    [Category("Unconfirmed")]
    public async Task Closes_the_connection_for_a_channel_above_the_maximum()
    {
        var connection = new ProtocolServer().Connect();
        var open = await connection.Client.OpenAsync();

        await connection.Client.SendAsync(Frames.Begin(channel: (ushort)(open.ChannelMax + 1)));

        await connection.Client.ExpectCloseAsync("amqp:connection:framing-error");
    }
}

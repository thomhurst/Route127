namespace Route127.Amqp.ProtocolTests.BrokerJ;

/// <summary>Idle timeouts (part 2, section 2.4.5), on a clock that the tests control.</summary>
/// <remarks>Same scenarios as https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport/connection/IdleTimeoutTest.java</remarks>
public class IdleTimeoutTests
{
    // brokerClosesIdleConnection, L52. The limit is twice the announced timeout, because the Python SDK sends empty frames only
    // while the application uses the connection. No source shows the limit of Azure.
    [Test]
    [Category("Unconfirmed")]
    public async Task Closes_the_connection_of_a_silent_client()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        var open = await connection.Client.OpenAsync();
        await Assert.That(open.IdleTimeOut).IsEqualTo(120_000u);

        server.Clock.Advance(TimeSpan.FromSeconds(239));
        await Assert.That(connection.Completion.IsCompleted).IsFalse();
        server.Clock.Advance(TimeSpan.FromSeconds(1));

        await connection.Client.ExpectCloseAsync("amqp:connection:forced");
        await connection.Client.SendAsync(Frames.Close());
        await connection.WaitForEndAsync();
    }

    // idleLine, L71.
    [Test]
    public async Task Empty_frames_keep_the_connection_of_both_sides()
    {
        var server = new ProtocolServer();
        var connection = server.Connect();
        await connection.Client.BeginAsync(Frames.Open(idleTimeOut: 120_000));

        // Ten minutes, in which neither side has anything to say.
        for (var minute = 0; minute < 10; minute++)
        {
            server.Clock.Advance(TimeSpan.FromMinutes(1));
            await connection.Client.ExpectEmptyFrameAsync();
            await connection.Client.SendAsync(Frames.Empty);

            // The answer proves that the server has read the empty frame before the clock moves on.
            await connection.Client.ExpectNothingElseAsync();
        }

        await connection.Client.CloseAsync();
    }
}

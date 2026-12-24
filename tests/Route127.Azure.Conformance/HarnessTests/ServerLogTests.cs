using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

public sealed class ServerLogTests
{
    [Test]
    public async Task It_finds_the_connections_that_the_server_still_holds()
    {
        const string Log = """
            2026-12-23T02:27:23.507Z Debug Route127.Amqp.Server.AmqpConnectionHost: Connection A started from [::ffff:172.17.0.1]:60952. ConnectionId=A
            2026-12-23T02:27:23.507Z Debug Route127.Amqp.Server.AmqpConnectionHost: Connection A opened. Client: max-frame-size 65536, idle-time-out 30001. Agreed channel-max 4999. ConnectionId=A
            2026-12-23T02:27:23.507Z Debug Route127.Amqp.Server.AmqpConnectionHost: Connection B started from [::ffff:172.17.0.1]:60953. ConnectionId=B
            2026-12-23T02:27:23.507Z Debug Route127.Amqp.Server.AmqpConnectionHost: Connection A ended. ConnectionId=A
            2026-12-23T02:27:23.507Z Debug Route127.Amqp.Server.AmqpConnectionHost: Connection C started from [::ffff:172.17.0.1]:60954. ConnectionId=C
            2026-12-23T02:27:23.507Z Debug Route127.Amqp.Server.AmqpConnectionHost: Connection C closed with amqp:connection:forced: The client was silent for too long. ConnectionId=C
            2026-12-23T02:27:23.507Z Debug Route127.Amqp.Server.AmqpConnectionHost: Connection C ended. ConnectionId=C
            """;

        await Assert.That(ServerLog.ReadConnections(Log)).IsEquivalentTo(
            [
                new LoggedConnection("A", 30_001, IsHeld: false),
                new LoggedConnection("B", null, IsHeld: true),
                new LoggedConnection("C", null, IsHeld: false, WasSilent: true),
            ]);
    }

    [Test]
    [Arguments(0.0, 0)]
    [Arguments(-0.9, 0)]
    [Arguments(-8.0, -7)]
    [Arguments(8.0, 8)]
    public async Task It_compares_clocks_within_the_precision_of_a_date_header(double dateSeconds, int expectedSeconds)
    {
        var now = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

        var clock = new ServerClock(ServerClock.Compare(now, now.AddSeconds(dateSeconds), now));

        await Assert.That(clock.Offset).IsEqualTo(TimeSpan.FromSeconds(expectedSeconds));
        await Assert.That(clock.Warning is null).IsEqualTo(expectedSeconds == 0);
    }
}

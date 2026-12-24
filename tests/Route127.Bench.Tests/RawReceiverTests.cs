using Route127.Bench.Load;
using Route127.Tests.Shared;

namespace Route127.Bench.Tests;

/// <summary>Checks the credit of the raw client against servers that behave differently from Route127.</summary>
public class RawReceiverTests
{
    [Test]
    [Arguments(0u)]
    [Arguments(7u)]
    [Arguments(uint.MaxValue)]
    public async Task Counts_deliveries_from_the_number_that_the_server_chose(uint initialDeliveryCount)
    {
        var (server, connection) = await ScriptedAmqpServer.ConnectAsync();
        await using var _ = connection;
        await using var __ = server;
        var receiving = StartReceiving(connection, isPeekLock: false, concurrency: 2);

        // AMQP 1.0, part 2, section 2.7.4: a receiver must not set the count before it has seen the attach of the sender.
        await Assert.That(await server.ReadFlowAsync()).IsEqualTo(((uint?)null, (uint?)2));

        server.AttachSender(initialDeliveryCount);
        server.SendTogether(2, settled: true);

        // With this concurrency, the client gives credit after each message.
        await Assert.That(await server.ReadFlowAsync()).IsEqualTo(((uint?)unchecked(initialDeliveryCount + 1), (uint?)2));
        await Assert.That(await server.ReadFlowAsync()).IsEqualTo(((uint?)unchecked(initialDeliveryCount + 2), (uint?)2));
        await Assert.That(receiving.IsCompleted).IsFalse();
    }

    [Test]
    [Arguments(true, 1)]
    [Arguments(true, 4)]
    [Arguments(false, 1)]
    [Arguments(false, 4)]
    public async Task More_messages_than_the_credit_allows_are_an_error(bool isPeekLock, int concurrency)
    {
        var (server, connection) = await ScriptedAmqpServer.ConnectAsync();
        await using var _ = connection;
        await using var __ = server;
        var receiving = StartReceiving(connection, isPeekLock, concurrency);
        await server.ReadFlowAsync();

        // The numbers wrap around between the first message and the last one.
        server.AttachSender(initialDeliveryCount: uint.MaxValue);
        server.SendTogether(concurrency + 1, settled: !isPeekLock);

        await Assert.That(() => receiving.WaitAsync(TestWait.Limit))
            .Throws<InvalidDataException>()
            .WithMessageContaining("more messages than the credit");
    }

    private static Task StartReceiving(ILoadConnection connection, bool isPeekLock, int concurrency) => connection.ReceiveAsync(
        new ReceiveRequest("queue", null, isPeekLock ? ReceiveStyle.PeekLock : ReceiveStyle.ReceiveAndDelete, concurrency),
        _ => { },
        CancellationToken.None);
}

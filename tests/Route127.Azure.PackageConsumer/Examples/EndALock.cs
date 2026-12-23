#region example
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Time.Testing;
using Route127.Azure;
#endregion

namespace Route127.Azure.PackageConsumer.Examples;

/// <summary>The example of a controlled clock. <see cref="DocumentationTests"/> compares its regions with the pages.</summary>
public class EndALock
{
    [Test]
    [Timeout(PackageTests.HangLimit)]
    public async Task Lock_ends_when_the_clock_advances(CancellationToken cancellationToken)
    {
        #region example
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);

        await using var bus = await Route127Azure.StartAsync(options =>
        {
            options.TimeProvider = time;
            options.AddQueue("orders", queue => queue.LockDuration = TimeSpan.FromMinutes(1));
        });

        await using var client = new ServiceBusClient(bus.ConnectionString);
        await client.CreateSender("orders").SendMessageAsync(new ServiceBusMessage("hello"));

        var receiver = client.CreateReceiver("orders");
        await receiver.ReceiveMessageAsync();

        // Ends the lock, so the queue delivers the message again.
        time.Advance(TimeSpan.FromMinutes(1));
        var again = await receiver.ReceiveMessageAsync(); // again.DeliveryCount is 2
        #endregion

        await Assert.That(again.DeliveryCount).IsEqualTo(2);
    }
}

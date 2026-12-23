#region example
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure;
#endregion

namespace Route127.Azure.PackageConsumer.Examples;

/// <summary>The first example of the documentation. <see cref="DocumentationTests"/> compares its regions with the pages.</summary>
public class SendAndReceive
{
    [Test]
    [Timeout(PackageTests.HangLimit)]
    public async Task Sends_receives_and_administers(CancellationToken cancellationToken)
    {
        #region example
        await using var bus = await Route127Azure.StartAsync(options =>
        {
            options.AddQueue("orders", queue => queue.MaxDeliveryCount = 3);
            options.AddTopic("events", topic => topic.AddSubscription("audit"));
        });

        await using var client = new ServiceBusClient(bus.ConnectionString);
        await client.CreateSender("orders").SendMessageAsync(new ServiceBusMessage("hello"));

        var receiver = client.CreateReceiver("orders");
        var message = await receiver.ReceiveMessageAsync();
        await receiver.CompleteMessageAsync(message);

        var admin = new ServiceBusAdministrationClient(bus.AdministrationConnectionString);
        await admin.CreateQueueAsync("invoices");
        #endregion

        await Assert.That(message.Body.ToString()).IsEqualTo("hello");
        await Assert.That((await admin.QueueExistsAsync("invoices", cancellationToken)).Value).IsTrue();
        await Assert.That((await admin.GetQueueAsync("orders", cancellationToken)).Value.MaxDeliveryCount).IsEqualTo(3);

        await client.CreateSender("events").SendMessageAsync(new ServiceBusMessage("event"), cancellationToken);
        var audit = client.CreateReceiver("events", "audit");
        var published = await audit.ReceiveMessageAsync(cancellationToken: cancellationToken);
        await Assert.That(published.Body.ToString()).IsEqualTo("event");
        await audit.CompleteMessageAsync(published, cancellationToken);
    }
}

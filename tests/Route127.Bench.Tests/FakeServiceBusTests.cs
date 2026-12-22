using Azure.Messaging.ServiceBus;
using Route127.Bench.Common;
using Route127.Bench.SampleServer;

namespace Route127.Bench.Tests;

/// <summary>What the benchmark tools need from the fake server.</summary>
public class FakeServiceBusTests
{
    /// <summary>Without the time of the lock, the processors of the SDK renew it at once, and the fake cannot do that.</summary>
    [Test]
    [Arguments(1)]
    [Arguments(3)]
    public async Task A_message_keeps_its_properties_and_gets_a_lock(int batchSize)
    {
        await using var bus = new Bus();
        var sent = Enumerable.Range(0, batchSize).Select(index => new ServiceBusMessage($"body-{index}")
        {
            MessageId = $"id-{index}",
            ApplicationProperties = { ["index"] = index },
        }).ToArray();
        if (sent is [var single])
        {
            await bus.Sender.SendMessageAsync(single);
        }
        else
        {
            await bus.Sender.SendMessagesAsync(sent);
        }

        await using var receiver = bus.Client.CreateReceiver(FakeServiceBus.Queue);
        for (var index = 0; index < batchSize; index++)
        {
            var received = await receiver.ReceiveMessageAsync();

            await Assert.That(received.Body.ToString()).IsEqualTo($"body-{index}");
            await Assert.That(received.MessageId).IsEqualTo($"id-{index}");
            await Assert.That(received.ApplicationProperties["index"]).IsEqualTo(index);
            await Assert.That(received.LockedUntil).IsGreaterThan(DateTimeOffset.UtcNow.AddMinutes(30));
            await receiver.CompleteMessageAsync(received);
        }
    }

    [Test]
    public async Task An_abandoned_message_comes_back()
    {
        await using var bus = new Bus();
        await bus.Sender.SendMessageAsync(new ServiceBusMessage("again"));
        await using var receiver = bus.Client.CreateReceiver(FakeServiceBus.Queue);

        await receiver.AbandonMessageAsync(await receiver.ReceiveMessageAsync());

        await Assert.That((await receiver.ReceiveMessageAsync()).Body.ToString()).IsEqualTo("again");
    }

    [Test]
    public async Task A_message_that_a_closed_receiver_held_goes_to_another()
    {
        await using var bus = new Bus();
        await bus.Sender.SendMessageAsync(new ServiceBusMessage("again"));
        await using (var first = bus.Client.CreateReceiver(FakeServiceBus.Queue))
        {
            await first.ReceiveMessageAsync();
        }

        await using var second = bus.Client.CreateReceiver(FakeServiceBus.Queue);

        await Assert.That((await second.ReceiveMessageAsync()).Body.ToString()).IsEqualTo("again");
    }

    private sealed class Bus : IAsyncDisposable
    {
        private readonly FakeServiceBus _server;

        public Bus()
        {
            var port = Docker.FindFreePort();
            _server = new FakeServiceBus(port);
            Client = new ServiceBusClient($"Endpoint=sb://127.0.0.1:{port};SharedAccessKeyName=bench;SharedAccessKey=bench;UseDevelopmentEmulator=true");
            Sender = Client.CreateSender(FakeServiceBus.Queue);
        }

        public ServiceBusClient Client { get; }

        public ServiceBusSender Sender { get; }

        public async ValueTask DisposeAsync()
        {
            await Client.DisposeAsync();
            _server.Dispose();
        }
    }
}

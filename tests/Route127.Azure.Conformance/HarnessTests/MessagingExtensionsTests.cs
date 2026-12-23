using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;
using Route127.Azure.Conformance.Messaging;

namespace Route127.Azure.Conformance.HarnessTests;

[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class MessagingExtensionsTests(Route127Session broker)
{
    [Test]
    public async Task ReceiveManyAsync_reports_messages_that_do_not_arrive(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["queue"]);

        // No message arrives, so the limit ends the wait at any speed.
        await Assert.That(async () => await receiver.ReceiveManyAsync(2, ct, TimeSpan.FromMilliseconds(50)))
            .Throws<TimeoutException>()
            .WithMessageContaining($"Received 0 of 2 messages from {scope["queue"]}");
    }

    [Test]
    public async Task ReceiveManyAsync_does_not_report_a_cancelled_test_as_missing_messages(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        await using var client = broker.CreateClient();
        await using var receiver = client.CreateReceiver(scope["queue"]);

        await Assert.That(async () => await receiver.ReceiveManyAsync(1, new CancellationToken(canceled: true)))
            .Throws<OperationCanceledException>();
    }
}

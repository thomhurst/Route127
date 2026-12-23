using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

public sealed class TopologyTests
{
    [Test]
    public async Task Defaults_are_those_of_the_administration_client()
    {
        var queue = new QueueDefinition("q");
        var topic = new TopicDefinition("t");
        var subscription = new SubscriptionDefinition("s");
        var sdkQueue = new CreateQueueOptions("q");
        var sdkTopic = new CreateTopicOptions("t");
        var sdkSubscription = new CreateSubscriptionOptions("t", "s");

        await Assert.That((queue.DefaultMessageTimeToLive, queue.LockDuration, queue.MaxDeliveryCount, queue.DuplicateDetectionHistoryTimeWindow))
            .IsEqualTo((sdkQueue.DefaultMessageTimeToLive, sdkQueue.LockDuration, sdkQueue.MaxDeliveryCount, sdkQueue.DuplicateDetectionHistoryTimeWindow));
        await Assert.That((topic.DefaultMessageTimeToLive, topic.DuplicateDetectionHistoryTimeWindow))
            .IsEqualTo((sdkTopic.DefaultMessageTimeToLive, sdkTopic.DuplicateDetectionHistoryTimeWindow));
        await Assert.That((subscription.DefaultMessageTimeToLive, subscription.LockDuration, subscription.MaxDeliveryCount))
            .IsEqualTo((sdkSubscription.DefaultMessageTimeToLive, sdkSubscription.LockDuration, sdkSubscription.MaxDeliveryCount));
    }

    [Test]
    public async Task Queues_come_after_their_forwarding_targets()
    {
        var topology = new Topology("chain")
        {
            Queues = [new("a") { ForwardTo = "b" }, new("b") { ForwardTo = "topic", ForwardDeadLetteredMessagesTo = "c" }, new("c")],
            Topics = [new("topic")],
        };

        await Assert.That(string.Join(' ', AdminProvisioner.SortByForwarding(topology).Select(queue => queue.Name))).IsEqualTo("c b a");
    }

    [Test]
    public async Task Queues_that_forward_in_a_circle_are_refused() =>
        await Assert.That(() => AdminProvisioner.SortByForwarding(new Topology("circle")
        {
            Queues = [new("a") { ForwardTo = "b" }, new("b") { ForwardTo = "a" }, new("c")],
        }))
            .Throws<ArgumentException>()
            .WithMessageContaining("circle: a, b.");
}

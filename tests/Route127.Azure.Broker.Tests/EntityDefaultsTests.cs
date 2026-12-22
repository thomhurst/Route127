namespace Route127.Azure.Broker.Tests;

public class EntityDefaultsTests
{
    [Test]
    public async Task Queue_gets_the_defaults_of_the_service()
    {
        var expected = new QueueDescription("q")
        {
            LockDuration = TimeSpan.FromMinutes(1),
            MaxDeliveryCount = 10,
            RequiresSession = false,
            DeadLetteringOnMessageExpiration = false,
            DefaultMessageTimeToLive = TimeSpan.MaxValue,
            AutoDeleteOnIdle = TimeSpan.MaxValue,
            RequiresDuplicateDetection = false,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10),
            MaxSizeInMegabytes = 1024,
            MaxMessageSizeInKilobytes = 256,
            EnableBatchedOperations = true,
            EnablePartitioning = false,
            Status = "Active",
        };

        await Assert.That(EntityDefaults.Fill(new QueueDescription("q"), 256)).IsEqualTo(expected);
    }

    [Test]
    public async Task Topic_gets_the_defaults_of_the_service()
    {
        var expected = new TopicDescription("t")
        {
            DefaultMessageTimeToLive = TimeSpan.MaxValue,
            AutoDeleteOnIdle = TimeSpan.MaxValue,
            RequiresDuplicateDetection = false,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(10),
            MaxSizeInMegabytes = 1024,
            MaxMessageSizeInKilobytes = 256,
            EnableBatchedOperations = true,
            EnablePartitioning = false,
            SupportOrdering = true,
            Status = "Active",
        };

        await Assert.That(EntityDefaults.Fill(new TopicDescription("t"), 256)).IsEqualTo(expected);
    }

    [Test]
    public async Task Subscription_gets_the_defaults_of_the_service()
    {
        var expected = new SubscriptionDescription("t", "s")
        {
            LockDuration = TimeSpan.FromMinutes(1),
            MaxDeliveryCount = 10,
            RequiresSession = false,
            DeadLetteringOnMessageExpiration = false,
            DeadLetteringOnFilterEvaluationExceptions = true,
            DefaultMessageTimeToLive = TimeSpan.MaxValue,
            AutoDeleteOnIdle = TimeSpan.MaxValue,
            EnableBatchedOperations = true,
            Status = "Active",
        };

        await Assert.That(EntityDefaults.Fill(new SubscriptionDescription("t", "s"))).IsEqualTo(expected);
    }

    [Test]
    public async Task Default_message_size_is_the_setting_of_the_server()
    {
        await Assert.That(EntityDefaults.Fill(new QueueDescription("q"), 512).MaxMessageSizeInKilobytes).IsEqualTo(512);
        await Assert.That(EntityDefaults.Fill(new TopicDescription("t"), 512).MaxMessageSizeInKilobytes).IsEqualTo(512);
    }

    [Test]
    public async Task Supplied_queue_values_are_kept()
    {
        var queue = new QueueDescription("q")
        {
            Origin = EntityOrigin.Configuration,
            LockDuration = TimeSpan.FromSeconds(30),
            MaxDeliveryCount = 3,
            RequiresSession = true,
            DeadLetteringOnMessageExpiration = true,
            DefaultMessageTimeToLive = TimeSpan.FromHours(1),
            AutoDeleteOnIdle = TimeSpan.FromHours(2),
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(20),
            MaxSizeInMegabytes = 2048,
            MaxMessageSizeInKilobytes = 100,
            EnableBatchedOperations = false,
            EnablePartitioning = true,
            Status = "Disabled",
            UserMetadata = "text",
            ForwardTo = "a",
            ForwardDeadLetteredMessagesTo = "b",
            AuthorizationRules = [new AuthorizationRule("key", "1", "2", ["Send"])],
        };

        await Assert.That(EntityDefaults.Fill(queue, 256)).IsEqualTo(queue);
    }

    [Test]
    public async Task Supplied_topic_values_are_kept()
    {
        var topic = new TopicDescription("t")
        {
            DefaultMessageTimeToLive = TimeSpan.FromHours(1),
            AutoDeleteOnIdle = TimeSpan.FromHours(2),
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromSeconds(20),
            MaxSizeInMegabytes = 2048,
            MaxMessageSizeInKilobytes = 100,
            EnableBatchedOperations = false,
            EnablePartitioning = true,
            SupportOrdering = false,
            Status = "SendDisabled",
            UserMetadata = "text",
        };

        await Assert.That(EntityDefaults.Fill(topic, 256)).IsEqualTo(topic);
    }

    [Test]
    public async Task Supplied_subscription_values_are_kept()
    {
        var subscription = new SubscriptionDescription("t", "s")
        {
            LockDuration = TimeSpan.FromSeconds(30),
            MaxDeliveryCount = 3,
            RequiresSession = true,
            DeadLetteringOnMessageExpiration = true,
            DeadLetteringOnFilterEvaluationExceptions = false,
            DefaultMessageTimeToLive = TimeSpan.FromHours(1),
            AutoDeleteOnIdle = TimeSpan.FromHours(2),
            EnableBatchedOperations = false,
            Status = "ReceiveDisabled",
            UserMetadata = "text",
            ForwardTo = "a",
            ForwardDeadLetteredMessagesTo = "b",
        };

        await Assert.That(EntityDefaults.Fill(subscription)).IsEqualTo(subscription);
    }

    [Test]
    public async Task Empty_forwarding_target_means_none()
    {
        var queue = EntityDefaults.Fill(new QueueDescription("q") { ForwardTo = "", ForwardDeadLetteredMessagesTo = "" }, 256);

        await Assert.That(queue.ForwardTo).IsNull();
        await Assert.That(queue.ForwardDeadLetteredMessagesTo).IsNull();
    }

    [Test]
    public async Task Defaults_are_valid()
    {
        await Assert.That(EntityValidation.Validate(EntityDefaults.Fill(new QueueDescription("q"), 256))).IsEmpty();
        await Assert.That(EntityValidation.Validate(EntityDefaults.Fill(new TopicDescription("t"), 256))).IsEmpty();
        await Assert.That(EntityValidation.Validate(EntityDefaults.Fill(new SubscriptionDescription("t", "s")))).IsEmpty();
    }
}

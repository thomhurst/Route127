// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs
//   (BasicQueueCrudOperations and BasicTopicCrudOperations with a premium namespace, GetNamespaceProperties)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;
using static Route127.Azure.Conformance.Administration.AdministrationExtensions;

namespace Route127.Azure.Conformance.Administration;

/// <summary>What the management API does differently, and what it still refuses, with the option for the Premium tier.</summary>
[NotInParallel(PremiumSession.Key)]
[ClassDataSource<PremiumSession>(Shared = SharedType.PerTestSession)]
public sealed class PremiumTests(PremiumSession broker)
{
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L95
    [Test]
    public async Task BasicQueueCrudOperations(CancellationToken ct)
    {
        var client = broker.CreateAdministrationClient();
        var options = new CreateQueueOptions(NewName())
        {
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(1),
            EnableBatchedOperations = false,
            DeadLetteringOnMessageExpiration = true,
            EnablePartitioning = false,
            LockDuration = TimeSpan.FromSeconds(45),
            MaxDeliveryCount = 8,
            MaxMessageSizeInKilobytes = 100_000,
            MaxSizeInMegabytes = 1024,
            RequiresDuplicateDetection = true,
            UserMetadata = nameof(BasicQueueCrudOperations),
            Status = EntityStatus.Disabled,
        };

        QueueProperties created = await client.CreateQueueAsync(options, ct);
        await Assert.That(new CreateQueueOptions(created)).IsEqualTo(options);
        await Assert.That((await client.GetQueueAsync(options.Name, ct)).Value).IsEqualTo(created);

        created.MaxDeliveryCount = 9;
        // The original changes it only by leaving it out. The highest value:
        // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-premium-messaging#large-messages-support
        created.MaxMessageSizeInKilobytes = 102_400;
        QueueProperties updated = await client.UpdateQueueAsync(created, ct);
        await Assert.That(updated).IsEqualTo(created);
        await Assert.That((await client.GetQueueAsync(options.Name, ct)).Value.MaxMessageSizeInKilobytes).IsEqualTo(102_400);

        updated.MaxMessageSizeInKilobytes = 102_401;
        await AssertInvalidAsync(client.UpdateQueueAsync(updated, ct));
        await AssertInvalidAsync(client.CreateQueueAsync(new CreateQueueOptions(NewName()) { MaxMessageSizeInKilobytes = 102_401 }, ct));
        await client.DeleteQueueAsync(options.Name, ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L229
    [Test]
    public async Task BasicTopicCrudOperations(CancellationToken ct)
    {
        var client = broker.CreateAdministrationClient();
        var options = new CreateTopicOptions(NewName())
        {
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(1),
            EnableBatchedOperations = true,
            EnablePartitioning = false,
            MaxMessageSizeInKilobytes = 100_000,
            MaxSizeInMegabytes = 1024,
            RequiresDuplicateDetection = true,
            UserMetadata = nameof(BasicTopicCrudOperations),
        };

        TopicProperties created = await client.CreateTopicAsync(options, ct);
        await Assert.That(new CreateTopicOptions(created)).IsEqualTo(options);
        await Assert.That((await client.GetTopicAsync(options.Name, ct)).Value).IsEqualTo(created);

        created.DefaultMessageTimeToLive = TimeSpan.FromDays(3);
        created.MaxMessageSizeInKilobytes = 102_400;
        TopicProperties updated = await client.UpdateTopicAsync(created, ct);
        await Assert.That(updated).IsEqualTo(created);
        await Assert.That((await client.GetTopicAsync(options.Name, ct)).Value.MaxMessageSizeInKilobytes).IsEqualTo(102_400);

        updated.MaxMessageSizeInKilobytes = 102_401;
        await AssertInvalidAsync(client.UpdateTopicAsync(updated, ct));
        await AssertInvalidAsync(client.CreateTopicAsync(new CreateTopicOptions(NewName()) { MaxMessageSizeInKilobytes = 102_401 }, ct));
        await client.DeleteTopicAsync(options.Name, ct);
    }

    // The default: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
    [Test]
    public async Task The_default_message_limit_is_1_MB(CancellationToken ct)
    {
        var client = broker.CreateAdministrationClient();
        var name = NewName();

        QueueProperties queue = await client.CreateQueueAsync(name, ct);
        TopicProperties topic = await client.CreateTopicAsync(name + "-topic", ct);

        await Assert.That((queue.MaxMessageSizeInKilobytes, topic.MaxMessageSizeInKilobytes)).IsEqualTo((1024L, 1024L));
        await client.DeleteQueueAsync(name, ct);
        await client.DeleteTopicAsync(name + "-topic", ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L962
    // No source has the number of units of a namespace that nobody scaled.
    [Test]
    [Category("Unconfirmed")]
    public async Task GetNamespaceProperties(CancellationToken ct)
    {
        NamespaceProperties properties = await broker.CreateAdministrationClient().GetNamespacePropertiesAsync(ct);

        await Assert.That(properties.Name).IsEqualTo("sbemulatorns");
        await Assert.That(properties.MessagingSku).IsEqualTo(MessagingSku.Premium);
        await Assert.That(properties.MessagingUnits).IsEqualTo(1);
    }

    // Premium in Azure has both. https://github.com/thomhurst/Route127/issues/57 has the reasons why Route127 has not.
    [Test]
    public async Task Partitioned_entities_and_non_exclusive_sessions_are_still_refused(CancellationToken ct)
    {
        var admin = broker.CreateAdministrationClient();
        await AssertInvalidAsync(admin.CreateQueueAsync(new CreateQueueOptions(NewName()) { EnablePartitioning = true }, ct));
        await AssertInvalidAsync(admin.CreateTopicAsync(new CreateTopicOptions(NewName()) { EnablePartitioning = true }, ct));

        await using var scope = await broker.CreateAsync(Topologies.SessionQueue, ct);
        await using var client = broker.CreateClient();
        var options = new ServiceBusSessionReceiverOptions { EnableNonExclusiveSession = true };
        await Assert.That(async () => await client.AcceptSessionAsync(scope["queue"], "session", options, ct)).Throws<NotSupportedException>();
    }
}

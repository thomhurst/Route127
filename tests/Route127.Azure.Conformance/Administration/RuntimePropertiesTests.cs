// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs
//   (GetQueueRuntimeInfo, GetSubscriptionRuntimeInfoTest, GetTopicRuntimeInfo)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;
using static Route127.Azure.Conformance.Administration.AdministrationExtensions;

namespace Route127.Azure.Conformance.Administration;

/// <summary>Counts and timestamps through <see cref="ServiceBusAdministrationClient"/>.</summary>
/// <remarks>
/// These tests list all the queues or topics. Counts of transfers need https://github.com/thomhurst/Route127/issues/33.
/// </remarks>
[NotInParallel(Route127Session.Exclusive)]
[ClassDataSource<Route127Session>(Shared = SharedType.Keyed, Key = Route127Session.Exclusive)]
public sealed class RuntimePropertiesTests(Route127Session broker)
{
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L503
    [Test]
    public async Task GetQueueRuntimeInfo(CancellationToken ct)
    {
        var admin = broker.CreateAdministrationClient();
        await using var client = broker.CreateClient();
        var name = NewName();
        await admin.CreateQueueAsync(name, ct);
        QueueProperties queue = await admin.GetQueueAsync(name, ct);
        queue.AutoDeleteOnIdle = TimeSpan.FromMinutes(100);
        await admin.UpdateQueueAsync(queue, ct);

        var sender = client.CreateSender(name);
        await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "3", ScheduledEnqueueTime = DateTimeOffset.UtcNow.AddDays(1) }, ct);
        await SendTwoAndDeadLetterOneAsync(sender, client.CreateReceiver(name), ct);

        var listed = (await admin.GetQueuesRuntimePropertiesAsync(ct).ToListAsync(ct)).Single(runtime => runtime.Name == name);
        await Assert.That(listed.CreatedAt).IsLessThan(listed.UpdatedAt);
        await Assert.That(listed.UpdatedAt).IsLessThan(listed.AccessedAt);
        await Assert.That(Describe(listed)).IsEqualTo((1, 1, 1, 3));
        await Assert.That(listed.SizeInBytes).IsGreaterThan(0);

        QueueRuntimeProperties single = await admin.GetQueueRuntimePropertiesAsync(name, ct);
        await Assert.That((single.CreatedAt, single.UpdatedAt, single.AccessedAt, single.SizeInBytes))
            .IsEqualTo((listed.CreatedAt, listed.UpdatedAt, listed.AccessedAt, listed.SizeInBytes));
        await Assert.That(Describe(single)).IsEqualTo(Describe(listed));

        await admin.DeleteQueueAsync(name, ct);

        static (long, long, long, long) Describe(QueueRuntimeProperties runtime) =>
            (runtime.ActiveMessageCount, runtime.DeadLetterMessageCount, runtime.ScheduledMessageCount, runtime.TotalMessageCount);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L562
    [Test]
    public async Task GetSubscriptionRuntimeInfoTest(CancellationToken ct)
    {
        var admin = broker.CreateAdministrationClient();
        await using var client = broker.CreateClient();
        var topic = await CreateUpdatedTopicAsync(admin, ct);
        SubscriptionProperties subscription = await admin.CreateSubscriptionAsync(topic, "sub", ct);
        subscription.AutoDeleteOnIdle = TimeSpan.FromMinutes(100);
        await admin.UpdateSubscriptionAsync(subscription, ct);

        var sender = client.CreateSender(topic);
        await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "3", ScheduledEnqueueTime = DateTimeOffset.UtcNow.AddDays(1) }, ct);
        await SendTwoAndDeadLetterOneAsync(sender, client.CreateReceiver(topic, "sub"), ct);

        var listed = (await admin.GetSubscriptionsRuntimePropertiesAsync(topic, ct).ToListAsync(ct)).Single();
        await Assert.That((listed.TopicName, listed.SubscriptionName)).IsEqualTo((topic, "sub"));
        await Assert.That(listed.CreatedAt).IsLessThan(listed.UpdatedAt);
        await Assert.That(listed.UpdatedAt).IsLessThan(listed.AccessedAt);
        await Assert.That((listed.ActiveMessageCount, listed.DeadLetterMessageCount, listed.TotalMessageCount)).IsEqualTo((1, 1, 2));

        SubscriptionRuntimeProperties single = await admin.GetSubscriptionRuntimePropertiesAsync(topic, "sub", ct);
        await Assert.That((single.TopicName, single.SubscriptionName)).IsEqualTo((topic, "sub"));
        await Assert.That((single.CreatedAt, single.UpdatedAt, single.AccessedAt)).IsEqualTo((listed.CreatedAt, listed.UpdatedAt, listed.AccessedAt));
        await Assert.That((single.ActiveMessageCount, single.DeadLetterMessageCount, single.TotalMessageCount)).IsEqualTo((1, 1, 2));

        await AssertTopicAsync(admin, topic, scheduledCount: 1, ct);
        await admin.DeleteTopicAsync(topic, ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L654
    [Test]
    public async Task GetTopicRuntimeInfo(CancellationToken ct)
    {
        var admin = broker.CreateAdministrationClient();
        var topic = await CreateUpdatedTopicAsync(admin, ct);
        await admin.CreateSubscriptionAsync(topic, "sub", ct);

        await AssertTopicAsync(admin, topic, scheduledCount: 0, ct);
        await admin.DeleteTopicAsync(topic, ct);
    }

    private static async Task<string> CreateUpdatedTopicAsync(ServiceBusAdministrationClient admin, CancellationToken ct)
    {
        var name = NewName();
        await admin.CreateTopicAsync(name, ct);
        TopicProperties topic = await admin.GetTopicAsync(name, ct);
        topic.AutoDeleteOnIdle = TimeSpan.FromMinutes(100);
        await admin.UpdateTopicAsync(topic, ct);

        return name;
    }

    private static async Task SendTwoAndDeadLetterOneAsync(ServiceBusSender sender, ServiceBusReceiver receiver, CancellationToken ct)
    {
        await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "1" }, ct);
        await sender.SendMessageAsync(new ServiceBusMessage { MessageId = "2" }, ct);
        await receiver.DeadLetterMessageAsync(await receiver.ReceiveMessageAsync(cancellationToken: ct), cancellationToken: ct);
    }

    /// <summary>Checks a topic with one subscription, in the list and on its own.</summary>
    private static async Task AssertTopicAsync(ServiceBusAdministrationClient admin, string name, long scheduledCount, CancellationToken ct)
    {
        var listed = (await admin.GetTopicsRuntimePropertiesAsync(ct).ToListAsync(ct)).Single(runtime => runtime.Name == name);
        await Assert.That(listed.CreatedAt).IsLessThan(listed.UpdatedAt);
        await Assert.That(listed.UpdatedAt).IsLessThan(listed.AccessedAt);
        await Assert.That((listed.SubscriptionCount, listed.ScheduledMessageCount)).IsEqualTo((1, scheduledCount));

        TopicRuntimeProperties single = await admin.GetTopicRuntimePropertiesAsync(name, ct);
        await Assert.That((single.CreatedAt, single.UpdatedAt, single.AccessedAt, single.SizeInBytes))
            .IsEqualTo((listed.CreatedAt, listed.UpdatedAt, listed.AccessedAt, listed.SizeInBytes));
        await Assert.That((single.SubscriptionCount, single.ScheduledMessageCount)).IsEqualTo((1, scheduledCount));
    }
}

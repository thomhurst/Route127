// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs
//   (BasicQueueCrudOperations, BasicTopicCrudOperations, ThrowsIfEntityDoesNotExist, ThrowsIfEntityAlreadyExists,
//   GetNamespaceProperties, ThrowsWhenAttemptingToUseDeadLetterPathOnQueueMethods)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/mgmt_tests/test_mgmt_queues.py (test_mgmt_queue_list_with_special_chars)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/admin/admin_client_test.go (TestAdminClient_ListQueues)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Azure;
using Azure.Core;
using Azure.Core.Pipeline;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;
using static Route127.Azure.Conformance.Administration.AdministrationExtensions;

namespace Route127.Azure.Conformance.Administration;

/// <summary>Queues, topics and namespace information through <see cref="ServiceBusAdministrationClient"/>.</summary>
/// <remarks>These tests list all the queues or topics.</remarks>
[NotInParallel(Route127Session.Exclusive)]
[ClassDataSource<Route127Session>(Shared = SharedType.Keyed, Key = Route127Session.Exclusive)]
public sealed class AdministrationTests(Route127Session broker)
{
    private const string PartitioningText = "Partitioned entities are not supported by Route127.";
    private const string LargeMessageText = "Messages larger than 1024 kilobytes are not supported by Route127.";

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L98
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
            ForwardDeadLetteredMessagesTo = null,
            ForwardTo = null,
            LockDuration = TimeSpan.FromSeconds(45),
            MaxDeliveryCount = 8,
            MaxSizeInMegabytes = 1024,
            RequiresDuplicateDetection = true,
            RequiresSession = false,
            UserMetadata = nameof(BasicQueueCrudOperations),
            Status = EntityStatus.Disabled,
        };
        options.AuthorizationRules.Add(new SharedAccessAuthorizationRule(
            "allClaims", [AccessRights.Manage, AccessRights.Send, AccessRights.Listen]));

        QueueProperties created = await client.CreateQueueAsync(options, ct);
        await Assert.That(created.MaxMessageSizeInKilobytes).IsEqualTo(256);
        await Assert.That(new CreateQueueOptions(created) { MaxMessageSizeInKilobytes = null }).IsEqualTo(options);

        QueueProperties read = await client.GetQueueAsync(options.Name, ct);
        await Assert.That(read).IsEqualTo(created);

        read.MaxDeliveryCount = 9;
        read.AuthorizationRules.Clear();
        read.AuthorizationRules.Add(new SharedAccessAuthorizationRule("noManage", [AccessRights.Send, AccessRights.Listen]));
        read.EnableBatchedOperations = true;
        read.Status = EntityStatus.Disabled;
        read.AutoDeleteOnIdle = TimeSpan.FromMinutes(6);
        read.MaxSizeInMegabytes = 1024;
        QueueProperties updated = await client.UpdateQueueAsync(read, ct);
        await Assert.That(updated).IsEqualTo(read);
        // The original does not read it again.
        await Assert.That((await client.GetQueueAsync(options.Name, ct)).Value).IsEqualTo(read);

        await Assert.That((await client.QueueExistsAsync(options.Name, ct)).Value).IsTrue();
        await Assert.That(await ListQueuesAsync(client, options.Name, ct)).IsEquivalentTo([options.Name]);

        await client.DeleteQueueAsync(updated.Name, ct);
        await AssertNotFoundAsync(client.GetQueueAsync(options.Name, ct));
        await Assert.That((await client.QueueExistsAsync(options.Name, ct)).Value).IsFalse();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L229
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task BasicTopicCrudOperations(bool supportOrdering, CancellationToken ct)
    {
        var client = broker.CreateAdministrationClient();
        var options = new CreateTopicOptions(NewName())
        {
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(1),
            EnableBatchedOperations = true,
            EnablePartitioning = false,
            MaxSizeInMegabytes = 1024,
            RequiresDuplicateDetection = true,
            UserMetadata = nameof(BasicTopicCrudOperations),
            SupportOrdering = supportOrdering,
        };
        options.AuthorizationRules.Add(new SharedAccessAuthorizationRule(
            "allClaims", [AccessRights.Manage, AccessRights.Send, AccessRights.Listen]));

        TopicProperties created = await client.CreateTopicAsync(options, ct);
        await Assert.That(created.MaxMessageSizeInKilobytes).IsEqualTo(256);
        await Assert.That(new CreateTopicOptions(created) { MaxMessageSizeInKilobytes = null }).IsEqualTo(options);

        TopicProperties read = await client.GetTopicAsync(options.Name, ct);
        await Assert.That(read).IsEqualTo(created);

        read.EnableBatchedOperations = false;
        read.DefaultMessageTimeToLive = TimeSpan.FromDays(3);
        read.DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(2);
        read.MaxSizeInMegabytes = 1024;
        TopicProperties updated = await client.UpdateTopicAsync(read, ct);
        await Assert.That(updated).IsEqualTo(read);
        // The original does not read it again.
        await Assert.That((await client.GetTopicAsync(options.Name, ct)).Value).IsEqualTo(read);

        await Assert.That((await client.TopicExistsAsync(options.Name, ct)).Value).IsTrue();
        var topics = await client.GetTopicsAsync(ct).ToListAsync(ct);
        await Assert.That(topics.Where(topic => topic.Name == options.Name)).HasSingleItem();

        await client.DeleteTopicAsync(updated.Name, ct);
        await AssertNotFoundAsync(client.GetTopicAsync(options.Name, ct));
        await Assert.That((await client.TopicExistsAsync(options.Name, ct)).Value).IsFalse();
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L744
    [Test]
    public async Task ThrowsIfEntityDoesNotExist(CancellationToken ct)
    {
        var client = broker.CreateAdministrationClient();

        await AssertNotFoundAsync(client.GetQueueAsync("NonExistingPath", ct));
        await AssertNotFoundAsync(client.GetTopicAsync("NonExistingTopic", ct));
        await AssertNotFoundAsync(client.GetSubscriptionAsync("NonExistingTopic", "NonExistingPath", ct));
        await AssertNotFoundAsync(client.UpdateQueueAsync(ServiceBusModelFactory.QueueProperties(
            "NonExistingPath", TimeSpan.FromMinutes(1), 1024, false, false, TimeSpan.MaxValue, TimeSpan.MaxValue, false,
            TimeSpan.FromMinutes(1), 10, true, EntityStatus.Active, null, null, "", false), ct));
        await AssertNotFoundAsync(client.UpdateTopicAsync(ServiceBusModelFactory.TopicProperties(
            "NonExistingPath", 1024, false, TimeSpan.MaxValue, TimeSpan.MaxValue, TimeSpan.FromMinutes(1), true,
            EntityStatus.Active, false), ct));
        await AssertNotFoundAsync(client.UpdateSubscriptionAsync(ServiceBusModelFactory.SubscriptionProperties(
            "NonExistingTopic", "NonExistingPath", TimeSpan.FromMinutes(1), false, TimeSpan.MaxValue, TimeSpan.MaxValue, false, 10,
            true, EntityStatus.Active, null, null, ""), ct));
        await AssertNotFoundAsync(client.DeleteQueueAsync("NonExistingPath", ct));
        await AssertNotFoundAsync(client.DeleteTopicAsync("NonExistingPath", ct));
        await AssertNotFoundAsync(client.DeleteSubscriptionAsync("NonExistingTopic", "NonExistingPath", ct));

        var (queue, topic) = (NewName(), NewName());
        await client.CreateQueueAsync(queue, ct);
        await client.CreateTopicAsync(topic, ct);

        await AssertNotFoundAsync(client.GetQueueAsync(topic, ct));
        await AssertNotFoundAsync(client.GetTopicAsync(queue, ct));

        await client.DeleteQueueAsync(queue, ct);
        await client.DeleteTopicAsync(topic, ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L825
    [Test]
    public async Task ThrowsIfEntityAlreadyExists(CancellationToken ct)
    {
        var client = broker.CreateAdministrationClient();
        var (queue, topic) = (NewName(), NewName());
        await client.CreateQueueAsync(queue, ct);
        await client.CreateTopicAsync(topic, ct);
        await client.CreateSubscriptionAsync(topic, "sub", ct);

        await AssertFailsAsync(client.CreateQueueAsync(queue, ct), ServiceBusFailureReason.MessagingEntityAlreadyExists);
        await AssertFailsAsync(client.CreateTopicAsync(topic, ct), ServiceBusFailureReason.MessagingEntityAlreadyExists);
        await AssertFailsAsync(client.CreateSubscriptionAsync(topic, "sub", ct), ServiceBusFailureReason.MessagingEntityAlreadyExists);

        await client.DeleteQueueAsync(queue, ct);
        await client.DeleteTopicAsync(topic, ct);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L962
    [Test]
    public async Task GetNamespaceProperties(CancellationToken ct)
    {
        NamespaceProperties properties = await broker.CreateAdministrationClient().GetNamespacePropertiesAsync(ct);

        await Assert.That(properties.Name).IsEqualTo("sbemulatorns");
        await Assert.That(properties.MessagingSku).IsEqualTo(MessagingSku.Standard);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Administration/ServiceBusManagementClientLiveTests.cs#L1036
    [Test]
    public async Task ThrowsWhenAttemptingToUseDeadLetterPathOnQueueMethods(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Topologies.Queue, ct);
        var client = broker.CreateAdministrationClient();
        var path = scope["queue"] + "/$DeadLetterQueue";

        await AssertInvalidAsync(client.GetQueueAsync(path, ct));
        await AssertInvalidAsync(client.GetQueueRuntimePropertiesAsync(path, ct));
    }

    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/mgmt_tests/test_mgmt_queues.py#L82
    [Test]
    public async Task Queue_with_special_characters_is_listed_read_and_deleted(CancellationToken ct)
    {
        var client = broker.CreateAdministrationClient();
        var name = NewName() + "txt/.-_123";

        await client.CreateQueueAsync(name, ct);

        await Assert.That(await ListQueuesAsync(client, name, ct)).IsEquivalentTo([name]);
        await Assert.That((await client.GetQueueAsync(name, ct)).Value.Name).IsEqualTo(name);
        await client.DeleteQueueAsync(name, ct);
        await Assert.That(await ListQueuesAsync(client, name, ct)).IsEmpty();
    }

    // The original has 3 queues. The SDK asks for 100 at once and goes on while it gets 100:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Administration/HttpRequestAndResponse.cs#L144-L156
    // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/admin/admin_client_test.go#L278
    [Test]
    public async Task List_of_several_pages_has_every_queue_once(CancellationToken ct)
    {
        var client = broker.CreateAdministrationClient();
        var prefix = NewName();
        var expected = Enumerable.Range(0, 101).Select(number => $"{prefix}-{number:D3}").ToArray();
        foreach (var name in expected)
        {
            await client.CreateQueueAsync(name, ct);
        }

        await Assert.That(await ListQueuesAsync(client, prefix, ct)).IsEquivalentTo(expected);

        foreach (var name in expected)
        {
            await client.DeleteQueueAsync(name, ct);
        }
    }

    [Test]
    public async Task Of_two_concurrent_creates_one_succeeds(CancellationToken ct)
    {
        var client = broker.CreateAdministrationClient();
        var name = NewName();

        var creates = Enumerable.Range(0, 2).Select(_ => client.CreateQueueAsync(name, ct)).ToArray();
        await ((Task)Task.WhenAll(creates)).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        await Assert.That(creates.Count(create => create.IsCompletedSuccessfully)).IsEqualTo(1);
        await AssertFailsAsync(creates.Single(create => create.IsFaulted), ServiceBusFailureReason.MessagingEntityAlreadyExists);
        await client.DeleteQueueAsync(name, ct);
    }

    [Test]
    public async Task Created_queue_can_be_used_at_once(CancellationToken ct)
    {
        var admin = broker.CreateAdministrationClient();
        await using var client = broker.CreateClient();
        var name = NewName();

        await admin.CreateQueueAsync(name, ct);
        await client.CreateSender(name).SendMessageAsync(new ServiceBusMessage("body"), ct);

        QueueRuntimeProperties runtime = await admin.GetQueueRuntimePropertiesAsync(name, ct);
        await Assert.That(runtime.ActiveMessageCount).IsEqualTo(1);
        var message = await client.CreateReceiver(name).ReceiveMessageAsync(cancellationToken: ct);
        await Assert.That(message.Body.ToString()).IsEqualTo("body");
        await admin.DeleteQueueAsync(name, ct);
    }

    // Route127 has no partitions: https://github.com/thomhurst/Route127/issues/57. The SDK turns status 400 into an ArgumentException:
    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Administration/HttpRequestAndResponse.cs
    [Test]
    public async Task Partitioned_entity_is_refused(CancellationToken ct)
    {
        var requests = new RequestCounter();
        var client = CreateCountingClient(requests);
        var name = NewName();

        await AssertUnsupportedAsync(client.CreateQueueAsync(new CreateQueueOptions(name) { EnablePartitioning = true }, ct), PartitioningText);
        await AssertUnsupportedAsync(client.CreateTopicAsync(new CreateTopicOptions(name) { EnablePartitioning = true }, ct), PartitioningText);

        // One for each call, so the SDK did not try again.
        await Assert.That(requests.Count).IsEqualTo(2);
        await Assert.That((await client.QueueExistsAsync(name, ct)).Value).IsFalse();
        await Assert.That((await client.TopicExistsAsync(name, ct)).Value).IsFalse();
    }

    // Only the Premium tier has a larger limit than 1 MB: https://github.com/thomhurst/Route127/issues/57.
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-premium-messaging#large-messages-support
    [Test]
    [Arguments(1025)]
    [Arguments(102_400)]
    public async Task Message_limit_above_1_MB_is_refused(long kilobytes, CancellationToken ct)
    {
        var requests = new RequestCounter();
        var client = CreateCountingClient(requests);
        var (queue, topic, missing) = (NewName(), NewName(), NewName());
        QueueProperties queueProperties = await client.CreateQueueAsync(new CreateQueueOptions(queue) { MaxMessageSizeInKilobytes = 1024 }, ct);
        TopicProperties topicProperties = await client.CreateTopicAsync(new CreateTopicOptions(topic) { MaxMessageSizeInKilobytes = 1024 }, ct);
        queueProperties.MaxMessageSizeInKilobytes = kilobytes;
        topicProperties.MaxMessageSizeInKilobytes = kilobytes;
        var before = requests.Count;

        await AssertUnsupportedAsync(
            client.CreateQueueAsync(new CreateQueueOptions(missing) { MaxMessageSizeInKilobytes = kilobytes }, ct), LargeMessageText);
        await AssertUnsupportedAsync(
            client.CreateTopicAsync(new CreateTopicOptions(missing) { MaxMessageSizeInKilobytes = kilobytes }, ct), LargeMessageText);
        await AssertUnsupportedAsync(client.UpdateQueueAsync(queueProperties, ct), LargeMessageText);
        await AssertUnsupportedAsync(client.UpdateTopicAsync(topicProperties, ct), LargeMessageText);

        await Assert.That(requests.Count - before).IsEqualTo(4);
        await Assert.That((await client.QueueExistsAsync(missing, ct)).Value).IsFalse();
        await Assert.That((await client.TopicExistsAsync(missing, ct)).Value).IsFalse();
        await Assert.That((await client.GetQueueAsync(queue, ct)).Value.MaxMessageSizeInKilobytes).IsEqualTo(1024);
        await Assert.That((await client.GetTopicAsync(topic, ct)).Value.MaxMessageSizeInKilobytes).IsEqualTo(1024);
        await client.DeleteQueueAsync(queue, ct);
        await client.DeleteTopicAsync(topic, ct);
    }

    private static async Task AssertUnsupportedAsync(Task operation, string text)
    {
        var exception = await Assert.That(async () => await operation).Throws<ArgumentException>();
        await Assert.That(exception!.Message).Contains(text);
        await Assert.That(exception.InnerException).IsTypeOf<RequestFailedException>();
    }

    private ServiceBusAdministrationClient CreateCountingClient(RequestCounter counter)
    {
        var options = new ServiceBusAdministrationClientOptions();
        options.AddPolicy(counter, HttpPipelinePosition.PerRetry);
        return new ServiceBusAdministrationClient(broker.AdministrationConnectionString, options);
    }

    private static async Task<List<string>> ListQueuesAsync(ServiceBusAdministrationClient client, string prefix, CancellationToken ct) =>
        [.. (await client.GetQueuesAsync(ct).ToListAsync(ct)).Select(queue => queue.Name).Where(name => name.StartsWith(prefix, StringComparison.Ordinal))];

    /// <summary>Counts the requests of one client, with those that the SDK repeats.</summary>
    private sealed class RequestCounter : HttpPipelineSynchronousPolicy
    {
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public override void OnSendingRequest(HttpMessage message) => Interlocked.Increment(ref _count);
    }
}

using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Administration;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

[NotInParallel(Route127Session.Exclusive)]
[ClassDataSource<Route127Session>(Shared = SharedType.Keyed, Key = Route127Session.Exclusive)]
public sealed class AdminProvisionerTests(Route127Session broker)
{
    // Each new rule has random keys.
    private static readonly SharedAccessAuthorizationRule SendRule = new("send", [AccessRights.Send]);
    private static readonly SharedAccessAuthorizationRule ListenRule = new("listen", [AccessRights.Listen]);

    private static readonly Topology Everything = new("everything")
    {
        Queues =
        [
            new("source")
            {
                AutoDeleteOnIdle = TimeSpan.FromHours(1),
                DefaultMessageTimeToLive = TimeSpan.FromDays(1),
                LockDuration = TimeSpan.FromSeconds(10),
                MaxDeliveryCount = 3,
                DeadLetteringOnMessageExpiration = true,
                ForwardTo = "target",
                ForwardDeadLetteredMessagesTo = "topic",
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(2),
                MaxSizeInMegabytes = 2048,
                Status = EntityStatus.SendDisabled,
                UserMetadata = "queue",
                AuthorizationRules = [SendRule],
            },
            new("target"),
            new("sessions") { RequiresSession = true },
        ],
        Topics =
        [
            new("topic")
            {
                AutoDeleteOnIdle = TimeSpan.FromHours(2),
                DefaultMessageTimeToLive = TimeSpan.FromDays(2),
                RequiresDuplicateDetection = true,
                DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(3),
                MaxSizeInMegabytes = 3072,
                Status = EntityStatus.Disabled,
                UserMetadata = "topic",
                AuthorizationRules = [ListenRule],
                Subscriptions =
                [
                    new("forwarding")
                    {
                        AutoDeleteOnIdle = TimeSpan.FromHours(3),
                        DefaultMessageTimeToLive = TimeSpan.FromDays(3),
                        LockDuration = TimeSpan.FromSeconds(20),
                        MaxDeliveryCount = 4,
                        DeadLetteringOnMessageExpiration = true,
                        DeadLetteringOnFilterEvaluationExceptions = false,
                        ForwardTo = "source",
                        ForwardDeadLetteredMessagesTo = "target",
                        Status = EntityStatus.ReceiveDisabled,
                        UserMetadata = "subscription",
                        Rules =
                        [
                            new("first", new SqlRuleFilter("size > @size") { Parameters = { ["@size"] = 10 } }, new SqlRuleAction("SET a = 1")),
                            new("second", new CorrelationRuleFilter { Subject = "red" }),
                        ],
                    },
                    new("plain") { RequiresSession = true },
                ],
            },
        ],
    };

    [Test]
    public async Task Every_option_reaches_the_broker_with_the_real_names_of_the_targets(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(Everything, ct);
        var client = broker.CreateAdministrationClient();

        var expectedQueue = new CreateQueueOptions(scope["source"])
        {
            AutoDeleteOnIdle = TimeSpan.FromHours(1),
            DefaultMessageTimeToLive = TimeSpan.FromDays(1),
            LockDuration = TimeSpan.FromSeconds(10),
            MaxDeliveryCount = 3,
            DeadLetteringOnMessageExpiration = true,
            ForwardTo = scope["target"],
            ForwardDeadLetteredMessagesTo = scope["topic"],
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(2),
            MaxSizeInMegabytes = 2048,
            Status = EntityStatus.SendDisabled,
            UserMetadata = "queue",
            AuthorizationRules = { SendRule },
        };
        QueueProperties queue = await client.GetQueueAsync(scope["source"], ct);
        // The service returns the full address of a target.
        await Assert.That(queue.ForwardTo).EndsWith("/" + scope["target"]);
        await Assert.That(queue.ForwardDeadLetteredMessagesTo).EndsWith("/" + scope["topic"]);
        await Assert.That(new CreateQueueOptions(queue)
        {
            ForwardTo = scope["target"], ForwardDeadLetteredMessagesTo = scope["topic"], MaxMessageSizeInKilobytes = null,
        }).IsEqualTo(expectedQueue);
        await Assert.That((await client.GetQueueAsync(scope["sessions"], ct)).Value.RequiresSession).IsTrue();

        TopicProperties topic = await client.GetTopicAsync(scope["topic"], ct);
        await Assert.That(new CreateTopicOptions(topic) { MaxMessageSizeInKilobytes = null }).IsEqualTo(new CreateTopicOptions(scope["topic"])
        {
            AutoDeleteOnIdle = TimeSpan.FromHours(2),
            DefaultMessageTimeToLive = TimeSpan.FromDays(2),
            RequiresDuplicateDetection = true,
            DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(3),
            MaxSizeInMegabytes = 3072,
            Status = EntityStatus.Disabled,
            UserMetadata = "topic",
            AuthorizationRules = { ListenRule },
        });

        SubscriptionProperties subscription = await client.GetSubscriptionAsync(scope["topic"], "forwarding", ct);
        await Assert.That(subscription.ForwardTo).EndsWith("/" + scope["source"]);
        await Assert.That(subscription.ForwardDeadLetteredMessagesTo).EndsWith("/" + scope["target"]);
        await Assert.That(new CreateSubscriptionOptions(subscription) { ForwardTo = null, ForwardDeadLetteredMessagesTo = null })
            .IsEqualTo(new CreateSubscriptionOptions(scope["topic"], "forwarding")
            {
                AutoDeleteOnIdle = TimeSpan.FromHours(3),
                DefaultMessageTimeToLive = TimeSpan.FromDays(3),
                LockDuration = TimeSpan.FromSeconds(20),
                MaxDeliveryCount = 4,
                DeadLetteringOnMessageExpiration = true,
                EnableDeadLetteringOnFilterEvaluationExceptions = false,
                Status = EntityStatus.ReceiveDisabled,
                UserMetadata = "subscription",
            });
        await Assert.That((await client.GetSubscriptionAsync(scope["topic"], "plain", ct)).Value.RequiresSession).IsTrue();

        await Assert.That(await GetRuleNamesAsync(client, scope["topic"], "forwarding", ct)).IsEqualTo("first second");
        await Assert.That(await GetRuleNamesAsync(client, scope["topic"], "plain", ct)).IsEqualTo("$Default");
        RuleProperties rule = await client.GetRuleAsync(scope["topic"], "forwarding", "first", ct);
        await Assert.That(rule.Filter).IsEqualTo(new SqlRuleFilter("size > @size") { Parameters = { ["@size"] = 10 } });
        await Assert.That(rule.Action).IsEqualTo(new SqlRuleAction("SET a = 1"));
    }

    [Test]
    public async Task Dispose_deletes_every_entity_even_when_the_test_deleted_some(CancellationToken ct)
    {
        var client = broker.CreateAdministrationClient();
        var scope = await broker.CreateAsync(Everything, ct);
        await client.DeleteSubscriptionAsync(scope["topic"], "forwarding", ct);
        await client.DeleteQueueAsync(scope["source"], ct);

        await scope.DisposeAsync();

        foreach (var name in new[] { "source", "target", "sessions" })
        {
            await Assert.That((await client.QueueExistsAsync(scope[name], ct)).Value).IsFalse();
        }

        await Assert.That((await client.TopicExistsAsync(scope["topic"], ct)).Value).IsFalse();
    }

    [Test]
    public async Task A_refused_entity_fails_with_the_error_of_the_broker_and_leaves_nothing(CancellationToken ct)
    {
        var topology = new Topology("refused")
        {
            Topics = [new("topic") { Subscriptions = [new("sub") { Rules = [new("rule", new SqlRuleFilter("a = = 1"))] }] }],
        };

        await Assert.That(async () => await broker.CreateAsync(topology, ct))
            .Throws<ArgumentException>()
            .WithMessageContaining("Invalid filter expression at position 4");
        var topics = await broker.CreateAdministrationClient().GetTopicsAsync(ct).ToListAsync(ct);
        await Assert.That(topics.Where(topic => topic.Name.StartsWith("r127-refused-", StringComparison.Ordinal))).IsEmpty();
    }

    [Test]
    public async Task A_failed_delete_does_not_stop_the_others_or_hide_the_creation_error()
    {
        var (creation, first, second) = (new InvalidOperationException("creation"), new TimeoutException("first"), new TimeoutException("second"));
        var deleted = false;

        Stack<Func<Task>> Deletes() => new(
        [
            () => Task.FromException(second),
            () => { deleted = true; return Task.CompletedTask; },
            () => Task.FromException(new ServiceBusException("gone", ServiceBusFailureReason.MessagingEntityNotFound)),
            () => Task.FromException(first),
        ]);

        var afterCreation = await Assert.That(() => AdminProvisioner.DeleteAllAsync(Deletes(), creation)).Throws<AggregateException>();
        await Assert.That(deleted).IsTrue();
        await Assert.That(afterCreation!.InnerExceptions.SequenceEqual([creation, first, second])).IsTrue();

        var onDispose = await Assert.That(() => AdminProvisioner.DeleteAllAsync(Deletes())).Throws<AggregateException>();
        await Assert.That(onDispose!.InnerExceptions.SequenceEqual([first, second])).IsTrue();
    }

    [Test]
    public async Task A_forwarding_target_outside_the_topology_is_refused(CancellationToken ct) =>
        await Assert.That(async () => await broker.CreateAsync(new("outside") { Queues = [new("q") { ForwardTo = "elsewhere" }] }, ct))
            .Throws<ArgumentException>()
            .WithMessageContaining("'q' forwards to 'elsewhere'");

    [Test]
    public async Task The_scope_names_the_topology_when_a_local_name_is_wrong(CancellationToken ct)
    {
        await using var scope = await broker.CreateAsync(new Topology("small") { Queues = [new("queue")] }, ct);

        await Assert.That(() => scope["topic"])
            .Throws<KeyNotFoundException>()
            .WithMessage("Topology 'small' has no queue or topic named 'topic'. It has: queue.");
    }

    private static async Task<string> GetRuleNamesAsync(
        ServiceBusAdministrationClient client, string topic, string subscription, CancellationToken ct) =>
        string.Join(' ', (await client.GetRulesAsync(topic, subscription, ct).ToListAsync(ct)).Select(rule => rule.Name));
}

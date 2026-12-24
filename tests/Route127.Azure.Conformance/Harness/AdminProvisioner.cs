using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

namespace Route127.Azure.Conformance.Harness;

/// <summary>Creates the entities of a topology through the management API, and deletes them when the scope is disposed.</summary>
internal sealed class AdminProvisioner(ServiceBusAdministrationClient client)
{
    public async Task<EntityScope> CreateAsync(Topology topology, CancellationToken cancellationToken)
    {
        var names = EntityNames.Assign(topology);
        var queues = SortByForwarding(topology);

        // How to delete what exists so far, in the order of creation.
        var deletes = new Stack<Func<Task>>();
        try
        {
            // A forwarding target must exist first. Topics forward nothing, and nothing forwards to a subscription.
            foreach (var topic in topology.Topics)
            {
                var options = ToOptions(topic, names);
                deletes.Push(() => client.DeleteTopicAsync(options.Name, CancellationToken.None));
                await client.CreateTopicAsync(options, cancellationToken);
            }

            foreach (var queue in queues)
            {
                var options = ToOptions(queue, names);
                deletes.Push(() => client.DeleteQueueAsync(options.Name, CancellationToken.None));
                await client.CreateQueueAsync(options, cancellationToken);
            }

            foreach (var topic in topology.Topics)
            {
                foreach (var subscription in topic.Subscriptions)
                {
                    var options = ToOptions(topic, subscription, names);
                    deletes.Push(() => client.DeleteSubscriptionAsync(options.TopicName, options.SubscriptionName, CancellationToken.None));
                    await CreateSubscriptionAsync(options, subscription.Rules, cancellationToken);
                }
            }
        }
        catch (Exception exception)
        {
            await DeleteAllAsync(deletes, exception);
            throw;
        }

        return new EntityScope(topology, names, () => DeleteAllAsync(deletes));
    }

    /// <summary>Returns the queues of a topology, each one after the queues that it forwards to.</summary>
    internal static IReadOnlyList<QueueDefinition> SortByForwarding(Topology topology)
    {
        var sorted = new List<QueueDefinition>();
        var remaining = topology.Queues.ToList();
        while (remaining.Count > 0)
        {
            var next = remaining.Find(queue => !remaining.Exists(other =>
                    other.Name == queue.ForwardTo || other.Name == queue.ForwardDeadLetteredMessagesTo))
                ?? throw new ArgumentException(
                    $"Queues of topology '{topology.Name}' forward to each other in a circle: {string.Join(", ", remaining.Select(queue => queue.Name))}.");
            remaining.Remove(next);
            sorted.Add(next);
        }

        return sorted;
    }

    private async Task CreateSubscriptionAsync(
        CreateSubscriptionOptions options, IReadOnlyList<RuleDefinition> rules, CancellationToken cancellationToken)
    {
        if (rules.Count == 0)
        {
            await client.CreateSubscriptionAsync(options, cancellationToken);
            return;
        }

        // The first rule takes the place of the default rule.
        await client.CreateSubscriptionAsync(options, ToOptions(rules[0]), cancellationToken);
        foreach (var rule in rules.Skip(1))
        {
            await client.CreateRuleAsync(options.TopicName, options.SubscriptionName, ToOptions(rule), cancellationToken);
        }
    }

    /// <summary>
    /// Runs every delete, also after one fails, and then throws the errors together. <paramref name="creationError"/> is the
    /// reason for the clean-up, if there is one, and comes first, so that a failed delete does not hide it.
    /// </summary>
    internal static async Task DeleteAllAsync(Stack<Func<Task>> deletes, Exception? creationError = null)
    {
        var errors = new List<Exception>();
        while (deletes.TryPop(out var delete))
        {
            try
            {
                await delete();
            }
            catch (ServiceBusException exception) when (exception.Reason == ServiceBusFailureReason.MessagingEntityNotFound)
            {
                // The test deleted it, or its creation failed.
            }
            catch (Exception exception)
            {
                errors.Add(exception);
            }
        }

        if (errors.Count > 0)
        {
            throw new AggregateException(
                "Could not delete every entity of the topology.", creationError is null ? errors : [creationError, .. errors]);
        }
    }

    private static CreateQueueOptions ToOptions(QueueDefinition queue, IReadOnlyDictionary<string, string> names)
    {
        var options = new CreateQueueOptions(names[queue.Name])
        {
            DefaultMessageTimeToLive = queue.DefaultMessageTimeToLive,
            LockDuration = queue.LockDuration,
            MaxDeliveryCount = queue.MaxDeliveryCount,
            RequiresSession = queue.RequiresSession,
            DeadLetteringOnMessageExpiration = queue.DeadLetteringOnMessageExpiration,
            ForwardTo = Translate(queue, queue.ForwardTo, names),
            ForwardDeadLetteredMessagesTo = Translate(queue, queue.ForwardDeadLetteredMessagesTo, names),
            RequiresDuplicateDetection = queue.RequiresDuplicateDetection,
            DuplicateDetectionHistoryTimeWindow = queue.DuplicateDetectionHistoryTimeWindow,
        };
        options.AutoDeleteOnIdle = queue.AutoDeleteOnIdle ?? options.AutoDeleteOnIdle;
        options.Status = queue.Status ?? options.Status;
        if (queue.UserMetadata is not null)
        {
            // The default is null, which the setter refuses.
            options.UserMetadata = queue.UserMetadata;
        }

        options.MaxSizeInMegabytes = queue.MaxSizeInMegabytes ?? options.MaxSizeInMegabytes;
        options.MaxMessageSizeInKilobytes = queue.MaxMessageSizeInKilobytes;
        foreach (var rule in queue.AuthorizationRules)
        {
            options.AuthorizationRules.Add(rule);
        }

        return options;
    }

    private static CreateTopicOptions ToOptions(TopicDefinition topic, IReadOnlyDictionary<string, string> names)
    {
        var options = new CreateTopicOptions(names[topic.Name])
        {
            DefaultMessageTimeToLive = topic.DefaultMessageTimeToLive,
            RequiresDuplicateDetection = topic.RequiresDuplicateDetection,
            DuplicateDetectionHistoryTimeWindow = topic.DuplicateDetectionHistoryTimeWindow,
        };
        options.AutoDeleteOnIdle = topic.AutoDeleteOnIdle ?? options.AutoDeleteOnIdle;
        options.Status = topic.Status ?? options.Status;
        if (topic.UserMetadata is not null)
        {
            // The default is null, which the setter refuses.
            options.UserMetadata = topic.UserMetadata;
        }

        options.MaxSizeInMegabytes = topic.MaxSizeInMegabytes ?? options.MaxSizeInMegabytes;
        options.MaxMessageSizeInKilobytes = topic.MaxMessageSizeInKilobytes;
        foreach (var rule in topic.AuthorizationRules)
        {
            options.AuthorizationRules.Add(rule);
        }

        return options;
    }

    private static CreateSubscriptionOptions ToOptions(
        TopicDefinition topic, SubscriptionDefinition subscription, IReadOnlyDictionary<string, string> names)
    {
        var options = new CreateSubscriptionOptions(names[topic.Name], subscription.Name)
        {
            DefaultMessageTimeToLive = subscription.DefaultMessageTimeToLive,
            LockDuration = subscription.LockDuration,
            MaxDeliveryCount = subscription.MaxDeliveryCount,
            RequiresSession = subscription.RequiresSession,
            DeadLetteringOnMessageExpiration = subscription.DeadLetteringOnMessageExpiration,
            ForwardTo = Translate(subscription, subscription.ForwardTo, names),
            ForwardDeadLetteredMessagesTo = Translate(subscription, subscription.ForwardDeadLetteredMessagesTo, names),
        };
        options.AutoDeleteOnIdle = subscription.AutoDeleteOnIdle ?? options.AutoDeleteOnIdle;
        options.Status = subscription.Status ?? options.Status;
        if (subscription.UserMetadata is not null)
        {
            // The default is null, which the setter refuses.
            options.UserMetadata = subscription.UserMetadata;
        }

        options.EnableDeadLetteringOnFilterEvaluationExceptions =
            subscription.DeadLetteringOnFilterEvaluationExceptions ?? options.EnableDeadLetteringOnFilterEvaluationExceptions;

        return options;
    }

    private static CreateRuleOptions ToOptions(RuleDefinition rule) => new(rule.Name, rule.Filter) { Action = rule.Action };

    private static string? Translate(EntityDefinition entity, string? target, IReadOnlyDictionary<string, string> names) =>
        target is null ? null
        : names.TryGetValue(target, out var name) ? name
        : throw new ArgumentException($"'{entity.Name}' forwards to '{target}', which is not a queue or topic of the same topology.");
}

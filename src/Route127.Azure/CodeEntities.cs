using Route127.Azure.Broker;

namespace Route127.Azure;

/// <summary>A subscription that the application added in code.</summary>
/// <param name="Description">The subscription.</param>
/// <param name="Rules">Its rules. None means the usual rule that matches every message.</param>
internal sealed record CodeSubscription(SubscriptionDescription Description, IReadOnlyList<RuleDescription> Rules);

/// <summary>The entities that the application added in code. They have the defaults of the management API.</summary>
internal sealed record CodeEntities(
    IReadOnlyList<TopicDescription> Topics, IReadOnlyList<QueueDescription> Queues, IReadOnlyList<CodeSubscription> Subscriptions)
{
    public static CodeEntities None { get; } = new([], [], []);

    /// <summary>Creates the entities, forwarding targets first.</summary>
    /// <exception cref="Route127ConfigurationException">Entities were refused. The message has the reason for each.</exception>
    public void CreateIn(INamespaceManager manager)
    {
        List<string> errors = [];

        foreach (var topic in Topics)
        {
            Check($"Topic '{topic.Name}'", manager.CreateTopic(topic).Error);
        }

        CreateQueues(Queues);

        foreach (var (subscription, rules) in Subscriptions)
        {
            var name = $"Subscription '{subscription.Name}' of topic '{subscription.TopicName}'";
            if (!Check(name, manager.CreateSubscription(subscription, rules.FirstOrDefault()).Error))
            {
                continue;
            }

            foreach (var rule in rules.Skip(1))
            {
                Check($"Rule '{rule.Name}' of subscription '{subscription.Name}'", manager.CreateRule(subscription.TopicName, subscription.Name, rule));
            }
        }

        if (errors.Count > 0)
        {
            throw new Route127ConfigurationException(string.Join('\n', ["The entities cannot be created:", .. errors]));
        }

        bool Check(string name, BrokerError error)
        {
            if (!error.IsSuccess)
            {
                errors.Add($"  {name}: {(error.Detail ?? error.Code.ToString()).ReplaceLineEndings(" ")}");
            }

            return error.IsSuccess;
        }

        // A queue can forward to one that was added after it, so those without their target wait for the next round.
        void CreateQueues(IReadOnlyList<QueueDescription> queues)
        {
            while (queues.Count > 0)
            {
                List<(QueueDescription Queue, BrokerError Error)> waiting = [];
                foreach (var queue in queues)
                {
                    var error = manager.CreateQueue(queue).Error;
                    if (error.Code == BrokerErrorCode.ForwardingTargetNotFound)
                    {
                        waiting.Add((queue, error));
                    }
                    else
                    {
                        Check($"Queue '{queue.Name}'", error);
                    }
                }

                if (waiting.Count == queues.Count)
                {
                    // Their targets do not exist, or they forward to each other in a circle.
                    waiting.ForEach(item => Check($"Queue '{item.Queue.Name}'", item.Error));
                    return;
                }

                queues = [.. waiting.Select(item => item.Queue)];
            }
        }
    }
}

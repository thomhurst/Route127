using System.Runtime.CompilerServices;
using System.Text.Json.Nodes;
using System.Xml;
using Azure.Messaging.ServiceBus.Administration;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// Builds a <c>Config.json</c>. It writes every option, because the defaults of the file differ from those of the
/// management API, and refuses an option that the file cannot express. The format is documented by
/// https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/ServiceBus-Emulator/Schema/Config-schema.json
/// </summary>
internal sealed class ConfigFile
{
    private readonly JsonArray _queues = [];
    private readonly JsonArray _topics = [];

    /// <summary>Adds one copy of a topology.</summary>
    /// <param name="topology">The entities to add.</param>
    /// <param name="names">The name in the broker for each local name of a queue or topic.</param>
    public void Add(Topology topology, IReadOnlyDictionary<string, string> names)
    {
        foreach (var queue in topology.Queues)
        {
            _queues.Add(ToJson(queue, names));
        }

        foreach (var topic in topology.Topics)
        {
            _topics.Add(ToJson(topic, names));
        }
    }

    public string ToJson() => new JsonObject
    {
        ["UserConfig"] = new JsonObject
        {
            ["Namespaces"] = new JsonArray(new JsonObject
            {
                ["Name"] = "sbemulatorns",
                ["Queues"] = _queues.DeepClone(),
                ["Topics"] = _topics.DeepClone(),
            }),
            ["Logging"] = new JsonObject { ["Type"] = "Console" },
        },
    }.ToJsonString();

    private static JsonObject ToJson(QueueDefinition queue, IReadOnlyDictionary<string, string> names)
    {
        RefuseCommonOptions(queue);
        Refuse(queue, queue.MaxSizeInMegabytes);
        Refuse(queue, queue.AuthorizationRules);

        var properties = new JsonObject
        {
            ["DefaultMessageTimeToLive"] = Duration(queue.DefaultMessageTimeToLive),
            ["LockDuration"] = Duration(queue.LockDuration),
            ["MaxDeliveryCount"] = queue.MaxDeliveryCount,
            ["RequiresSession"] = queue.RequiresSession,
            ["DeadLetteringOnMessageExpiration"] = queue.DeadLetteringOnMessageExpiration,
            ["RequiresDuplicateDetection"] = queue.RequiresDuplicateDetection,
            ["DuplicateDetectionHistoryTimeWindow"] = Duration(queue.DuplicateDetectionHistoryTimeWindow),
        };
        AddForwarding(properties, queue, queue.ForwardTo, queue.ForwardDeadLetteredMessagesTo, names);

        return new JsonObject { ["Name"] = names[queue.Name], ["Properties"] = properties };
    }

    private static JsonObject ToJson(TopicDefinition topic, IReadOnlyDictionary<string, string> names)
    {
        RefuseCommonOptions(topic);
        Refuse(topic, topic.MaxSizeInMegabytes);
        Refuse(topic, topic.AuthorizationRules);

        return new JsonObject
        {
            ["Name"] = names[topic.Name],
            ["Properties"] = new JsonObject
            {
                ["DefaultMessageTimeToLive"] = Duration(topic.DefaultMessageTimeToLive),
                ["RequiresDuplicateDetection"] = topic.RequiresDuplicateDetection,
                ["DuplicateDetectionHistoryTimeWindow"] = Duration(topic.DuplicateDetectionHistoryTimeWindow),
            },
            ["Subscriptions"] = new JsonArray([.. topic.Subscriptions.Select(subscription => ToJson(subscription, names))]),
        };
    }

    private static JsonObject ToJson(SubscriptionDefinition subscription, IReadOnlyDictionary<string, string> names)
    {
        RefuseCommonOptions(subscription);
        Refuse(subscription, subscription.DeadLetteringOnFilterEvaluationExceptions);

        var properties = new JsonObject
        {
            ["DefaultMessageTimeToLive"] = Duration(subscription.DefaultMessageTimeToLive),
            ["LockDuration"] = Duration(subscription.LockDuration),
            ["MaxDeliveryCount"] = subscription.MaxDeliveryCount,
            ["RequiresSession"] = subscription.RequiresSession,
            ["DeadLetteringOnMessageExpiration"] = subscription.DeadLetteringOnMessageExpiration,
        };
        AddForwarding(properties, subscription, subscription.ForwardTo, subscription.ForwardDeadLetteredMessagesTo, names);

        return new JsonObject
        {
            ["Name"] = subscription.Name,
            ["Properties"] = properties,
            ["Rules"] = new JsonArray([.. subscription.Rules.Select(ToJson)]),
        };
    }

    private static JsonObject ToJson(RuleDefinition rule)
    {
        var properties = rule.Filter switch
        {
            // Includes TrueRuleFilter and FalseRuleFilter, whose expressions are 1=1 and 1=0.
            SqlRuleFilter { Parameters.Count: 0 } sql => new JsonObject
            {
                ["FilterType"] = "Sql",
                ["SqlFilter"] = new JsonObject { ["SqlExpression"] = sql.SqlExpression },
            },
            CorrelationRuleFilter correlation => new JsonObject
            {
                ["FilterType"] = "Correlation",
                ["CorrelationFilter"] = ToJson(rule, correlation),
            },
            _ => throw NotExpressible($"The filter of rule '{rule.Name}', a {rule.Filter.GetType().Name} with parameters or of an unknown type,"),
        };

        switch (rule.Action)
        {
            case null:
                break;
            case SqlRuleAction { Parameters.Count: 0 } sql:
                properties["Action"] = new JsonObject { ["SqlExpression"] = sql.SqlExpression };
                break;
            default:
                throw NotExpressible($"The action of rule '{rule.Name}', which has parameters or an unknown type,");
        }

        return new JsonObject { ["Name"] = rule.Name, ["Properties"] = properties };
    }

    private static JsonObject ToJson(RuleDefinition rule, CorrelationRuleFilter filter)
    {
        var json = new JsonObject();
        AddWhenSet("ContentType", filter.ContentType);
        AddWhenSet("CorrelationId", filter.CorrelationId);
        AddWhenSet("Label", filter.Subject);
        AddWhenSet("MessageId", filter.MessageId);
        AddWhenSet("ReplyTo", filter.ReplyTo);
        AddWhenSet("ReplyToSessionId", filter.ReplyToSessionId);
        AddWhenSet("SessionId", filter.SessionId);
        AddWhenSet("To", filter.To);

        if (filter.ApplicationProperties.Count > 0)
        {
            json["Properties"] = new JsonObject(filter.ApplicationProperties.Select(property =>
                KeyValuePair.Create(property.Key, ToJson(rule, property.Key, property.Value))));
        }

        return json.Count > 0 ? json : throw NotExpressible($"The empty correlation filter of rule '{rule.Name}'");

        void AddWhenSet(string name, string? value)
        {
            if (value is not null)
            {
                json[name] = value;
            }
        }
    }

    private static JsonNode? ToJson(RuleDefinition rule, string property, object value) => value switch
    {
        string text => JsonValue.Create(text),
        bool flag => JsonValue.Create(flag),
        int number => JsonValue.Create(number),
        long number => JsonValue.Create(number),
        double number => JsonValue.Create(number),
        _ => throw NotExpressible($"The {value.GetType().Name} value of '{property}' in the correlation filter of rule '{rule.Name}'"),
    };

    private static void AddForwarding(
        JsonObject properties,
        EntityDefinition entity,
        string? forwardTo,
        string? forwardDeadLetteredMessagesTo,
        IReadOnlyDictionary<string, string> names)
    {
        Add("ForwardTo", forwardTo);
        Add("ForwardDeadLetteredMessagesTo", forwardDeadLetteredMessagesTo);

        void Add(string option, string? target)
        {
            if (target is not null)
            {
                properties[option] = names.TryGetValue(target, out var name)
                    ? name
                    : throw new ArgumentException($"{option} of '{entity.Name}' names '{target}', which is not a queue or topic of the same topology.");
            }
        }
    }

    private static string Duration(TimeSpan value) => XmlConvert.ToString(value);

    private static void RefuseCommonOptions(EntityDefinition entity)
    {
        Refuse(entity, entity.AutoDeleteOnIdle);
        Refuse(entity, entity.Status);
        Refuse(entity, entity.UserMetadata);
    }

    /// <summary>Throws when an option that the file has no property for is set.</summary>
    private static void Refuse(EntityDefinition entity, object? value, [CallerArgumentExpression(nameof(value))] string option = "")
    {
        if (value is not null)
        {
            throw NotExpressible($"{option[(option.LastIndexOf('.') + 1)..]} of '{entity.Name}'");
        }
    }

    private static NotSupportedException NotExpressible(string subject) =>
        new($"{subject} cannot be expressed in Config.json. A test that needs it has to wait for the management API (#36).");
}

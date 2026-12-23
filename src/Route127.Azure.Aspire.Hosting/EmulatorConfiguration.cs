// Adapted from microsoft/aspire at 5c94a6324b8e4ad95af4397cbd16994715a9ece7
//   src/Aspire.Hosting.Azure.ServiceBus/AzureServiceBusExtensions.cs (CreateEmulatorConfigJson)
// Copyright (c) .NET Foundation and Contributors. Licensed under the MIT License.
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Xml;
using Aspire.Hosting.ApplicationModel;
using Aspire.Hosting.Azure;

namespace Route127.Azure;

internal sealed record ConfigurationFileAnnotation(string Path) : IResourceAnnotation;

internal sealed record ConfigurationAnnotation(Action<JsonNode> Configure) : IResourceAnnotation;

/// <summary>
/// Creates the <c>Config.json</c> of a resource. Aspire keeps its lists of entities internal, so this finds them in the
/// application model.
/// </summary>
internal static class EmulatorConfiguration
{
    private static readonly JsonSerializerOptions Indented = new() { WriteIndented = true };

    /// <summary>
    /// Refuses a file together with anything that it would silently replace, and names in code that Service Bus does not allow.
    /// The server refuses those names too, but only in the log of the container.
    /// </summary>
    public static void Validate(AzureServiceBusResource serviceBus, IEnumerable<IResource> resources)
    {
        if (!serviceBus.TryGetLastAnnotation<ConfigurationFileAnnotation>(out _))
        {
            CheckNames(serviceBus, CreateDocument(serviceBus, [.. resources]));

            return;
        }

        if (serviceBus.HasAnnotationOfType<ConfigurationAnnotation>())
        {
            throw new InvalidOperationException(
                $"'{serviceBus.Name}' uses WithConfigurationFile and WithConfiguration. Use only one of them.");
        }

        var entity = resources.FirstOrDefault(resource =>
            resource is AzureServiceBusQueueResource queue && queue.Parent == serviceBus
            || resource is AzureServiceBusTopicResource topic && topic.Parent == serviceBus);
        if (entity is not null)
        {
            throw new InvalidOperationException(
                $"'{serviceBus.Name}' uses WithConfigurationFile, but '{entity.Name}' is declared in code. Put every entity in the file, or every entity in code.");
        }
    }

    public static ContainerFile CreateFile(AzureServiceBusResource serviceBus, IEnumerable<IResource> resources)
    {
        if (serviceBus.TryGetLastAnnotation<ConfigurationFileAnnotation>(out var file))
        {
            return new ContainerFile { Name = ServerImage.ConfigFileName, SourcePath = file.Path };
        }

        var (document, _) = CreateDocument(serviceBus, [.. resources]);

        return new ContainerFile { Name = ServerImage.ConfigFileName, Contents = document.ToJsonString(Indented) };
    }

    /// <summary>
    /// Throws when a name is not allowed. Skips whatever a callback has given another type, because the server reports that.
    /// </summary>
    private static void CheckNames(AzureServiceBusResource serviceBus, GeneratedDocument generated)
    {
        List<string> problems = [];
        foreach (var configured in Items(Find(generated.Document, "UserConfig"), "Namespaces"))
        {
            foreach (var queue in Items(configured, "Queues"))
            {
                Check(Describe("Queue", queue), queue, EntityName.CheckQueueOrTopic);
            }

            foreach (var topic in Items(configured, "Topics"))
            {
                Check(Describe("Topic", topic), topic, EntityName.CheckQueueOrTopic);
                foreach (var subscription in Items(topic, "Subscriptions"))
                {
                    Check(Describe("Subscription", subscription), subscription, EntityName.CheckSubscription);
                    foreach (var rule in Items(subscription, "Rules"))
                    {
                        Check(Describe("Rule of subscription", subscription), rule, EntityName.CheckRule);
                    }
                }
            }
        }

        if (problems.Count > 0)
        {
            throw new InvalidOperationException(
                $"'{serviceBus.Name}' has names that Service Bus does not allow:{Environment.NewLine}{string.Join(Environment.NewLine, problems)}");
        }

        void Check(string description, JsonObject item, Func<string?, EntityNameProblem?> check)
        {
            if (TryGetName(item, out var name) && check(name) is { } problem)
            {
                // The reason can repeat a name with a line break.
                var reason = string.Concat(problem.Reason.Trim().Select(c => char.IsControl(c) ? ' ' : c));
                problems.Add($"  {description}: \"{Escape(name)}\" is not allowed. {reason}");
            }
        }

        // A callback can rename an entity, so its resource is easier to find. It can also add one that has no resource.
        string Describe(string kind, JsonObject item) => generated.Resources.TryGetValue(item, out var resource)
            ? $"{kind} '{resource.Name}'"
            : $"{kind} '{(TryGetName(item, out var name) ? Escape(name) : "")}'";

        static bool TryGetName(JsonObject item, out string name)
        {
            var value = Find(item, "Name");
            name = "";

            // Null is the same as no name.
            return value is null || (value is JsonValue text && text.TryGetValue(out name!));
        }

        static string Escape(string text) => JavaScriptEncoder.UnsafeRelaxedJsonEscaping.Encode(text);

        static IEnumerable<JsonObject> Items(JsonNode? parent, string name) =>
            (Find(parent, name) as JsonArray)?.OfType<JsonObject>() ?? [];

        // The server ignores case, and uses the last one.
        static JsonNode? Find(JsonNode? parent, string name) =>
            (parent as JsonObject)?.LastOrDefault(property => property.Key.Equals(name, StringComparison.OrdinalIgnoreCase)).Value;
    }

    /// <summary>Creates the document, and changes it with the callbacks of <c>WithConfiguration</c>.</summary>
    private static GeneratedDocument CreateDocument(AzureServiceBusResource serviceBus, IReadOnlyList<IResource> resources)
    {
        Dictionary<JsonNode, IResource> owners = new(ReferenceEqualityComparer.Instance);
        var queues = resources.OfType<AzureServiceBusQueueResource>().Where(queue => queue.Parent == serviceBus);
        var topics = resources.OfType<AzureServiceBusTopicResource>().Where(topic => topic.Parent == serviceBus);
        var subscriptions = resources.OfType<AzureServiceBusSubscriptionResource>().ToLookup(subscription => subscription.Parent);

        var document = new JsonObject
        {
            ["UserConfig"] = new JsonObject
            {
                ["Namespaces"] = new JsonArray(new JsonObject
                {
                    ["Name"] = serviceBus.Name,
                    ["Queues"] = ToArray(queues, queue => Own(queue, ToJson(queue))),
                    ["Topics"] = ToArray(topics, topic => Own(topic, ToJson(
                        topic, ToArray(subscriptions[topic], subscription => Own(subscription, ToJson(subscription)))))),
                }),
                // Aspire shows the output of the container.
                ["Logging"] = new JsonObject { ["Type"] = "Console" },
            },
        };
        foreach (var annotation in serviceBus.Annotations.OfType<ConfigurationAnnotation>())
        {
            annotation.Configure(document);
        }

        return new GeneratedDocument(document, owners);

        JsonObject Own(IResource resource, JsonObject json)
        {
            owners.Add(json, resource);

            return json;
        }
    }

    private static JsonObject ToJson(AzureServiceBusQueueResource queue) => new()
    {
        ["Name"] = queue.QueueName,
        ["Properties"] = WithoutNulls(new()
        {
            ["DeadLetteringOnMessageExpiration"] = queue.DeadLetteringOnMessageExpiration,
            ["DefaultMessageTimeToLive"] = ToText(queue.DefaultMessageTimeToLive),
            ["DuplicateDetectionHistoryTimeWindow"] = ToText(queue.DuplicateDetectionHistoryTimeWindow),
            ["ForwardDeadLetteredMessagesTo"] = queue.ForwardDeadLetteredMessagesTo,
            ["ForwardTo"] = queue.ForwardTo,
            ["LockDuration"] = ToText(queue.LockDuration),
            ["MaxDeliveryCount"] = queue.MaxDeliveryCount,
            ["RequiresDuplicateDetection"] = queue.RequiresDuplicateDetection,
            ["RequiresSession"] = queue.RequiresSession,
        }),
    };

    private static JsonObject ToJson(AzureServiceBusTopicResource topic, JsonArray subscriptions) => new()
    {
        ["Name"] = topic.TopicName,
        ["Properties"] = WithoutNulls(new()
        {
            ["DefaultMessageTimeToLive"] = ToText(topic.DefaultMessageTimeToLive),
            ["DuplicateDetectionHistoryTimeWindow"] = ToText(topic.DuplicateDetectionHistoryTimeWindow),
            ["RequiresDuplicateDetection"] = topic.RequiresDuplicateDetection,
        }),
        ["Subscriptions"] = subscriptions,
    };

    private static JsonObject ToJson(AzureServiceBusSubscriptionResource subscription) => new()
    {
        ["Name"] = subscription.SubscriptionName,
        ["Properties"] = WithoutNulls(new()
        {
            ["DeadLetteringOnMessageExpiration"] = subscription.DeadLetteringOnMessageExpiration,
            ["DefaultMessageTimeToLive"] = ToText(subscription.DefaultMessageTimeToLive),
            ["ForwardDeadLetteredMessagesTo"] = subscription.ForwardDeadLetteredMessagesTo,
            ["ForwardTo"] = subscription.ForwardTo,
            ["LockDuration"] = ToText(subscription.LockDuration),
            ["MaxDeliveryCount"] = subscription.MaxDeliveryCount,
            ["RequiresSession"] = subscription.RequiresSession,
        }),
        ["Rules"] = ToArray(subscription.Rules, ToJson),
    };

    private static JsonObject ToJson(AzureServiceBusRule rule)
    {
        // Aspire has no property for a SQL expression. Without one from WithConfiguration, the server names the rule that lacks it.
        if (rule.FilterType == AzureServiceBusFilterType.SqlFilter)
        {
            return new JsonObject { ["Name"] = rule.Name, ["Properties"] = new JsonObject { ["FilterType"] = "Sql" } };
        }

        var filter = rule.CorrelationFilter;

        return new JsonObject
        {
            ["Name"] = rule.Name,
            ["Properties"] = new JsonObject
            {
                ["FilterType"] = "Correlation",
                ["CorrelationFilter"] = WithoutNulls(new()
                {
                    ["ContentType"] = filter.ContentType,
                    ["CorrelationId"] = filter.CorrelationId,
                    ["Label"] = filter.Subject,
                    ["MessageId"] = filter.MessageId,
                    ["ReplyTo"] = filter.ReplyTo,
                    ["ReplyToSessionId"] = filter.ReplyToSessionId,
                    ["SessionId"] = filter.SessionId,
                    ["To"] = filter.SendTo,
                    ["Properties"] = filter.Properties.Count == 0 ? null : JsonSerializer.SerializeToNode(filter.Properties),
                }),
            },
        };
    }

    private static string? ToText(TimeSpan? duration) => duration is { } value ? XmlConvert.ToString(value) : null;

    private static JsonArray ToArray<T>(IEnumerable<T> items, Func<T, JsonObject> convert) => new([.. items.Select(convert)]);

    private static JsonObject WithoutNulls(JsonObject json)
    {
        foreach (var name in json.Where(property => property.Value is null).Select(property => property.Key).ToList())
        {
            json.Remove(name);
        }

        return json;
    }

    /// <param name="Document">The content of the file.</param>
    /// <param name="Resources">The resource of each queue, topic and subscription in the document. Compares by reference.</param>
    private sealed record GeneratedDocument(JsonObject Document, IReadOnlyDictionary<JsonNode, IResource> Resources);
}

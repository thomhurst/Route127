// Adapted from microsoft/aspire at 5c94a6324b8e4ad95af4397cbd16994715a9ece7
//   src/Aspire.Hosting.Azure.ServiceBus/AzureServiceBusExtensions.cs (CreateEmulatorConfigJson)
// Copyright (c) .NET Foundation and Contributors. Licensed under the MIT License.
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

    /// <summary>Refuses a file together with anything that it would silently replace.</summary>
    public static void Validate(AzureServiceBusResource serviceBus, IEnumerable<IResource> resources)
    {
        if (!serviceBus.TryGetLastAnnotation<ConfigurationFileAnnotation>(out _))
        {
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

        var document = CreateDocument(serviceBus, [.. resources]);
        foreach (var annotation in serviceBus.Annotations.OfType<ConfigurationAnnotation>())
        {
            annotation.Configure(document);
        }

        return new ContainerFile { Name = ServerImage.ConfigFileName, Contents = document.ToJsonString(Indented) };
    }

    private static JsonObject CreateDocument(AzureServiceBusResource serviceBus, IReadOnlyList<IResource> resources)
    {
        var queues = resources.OfType<AzureServiceBusQueueResource>().Where(queue => queue.Parent == serviceBus);
        var topics = resources.OfType<AzureServiceBusTopicResource>().Where(topic => topic.Parent == serviceBus);
        var subscriptions = resources.OfType<AzureServiceBusSubscriptionResource>().ToLookup(subscription => subscription.Parent);

        return new JsonObject
        {
            ["UserConfig"] = new JsonObject
            {
                ["Namespaces"] = new JsonArray(new JsonObject
                {
                    ["Name"] = serviceBus.Name,
                    ["Queues"] = ToArray(queues, ToJson),
                    ["Topics"] = ToArray(topics, topic => ToJson(topic, subscriptions[topic])),
                }),
                // Aspire shows the output of the container.
                ["Logging"] = new JsonObject { ["Type"] = "Console" },
            },
        };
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

    private static JsonObject ToJson(AzureServiceBusTopicResource topic, IEnumerable<AzureServiceBusSubscriptionResource> subscriptions) => new()
    {
        ["Name"] = topic.TopicName,
        ["Properties"] = WithoutNulls(new()
        {
            ["DefaultMessageTimeToLive"] = ToText(topic.DefaultMessageTimeToLive),
            ["DuplicateDetectionHistoryTimeWindow"] = ToText(topic.DuplicateDetectionHistoryTimeWindow),
            ["RequiresDuplicateDetection"] = topic.RequiresDuplicateDetection,
        }),
        ["Subscriptions"] = ToArray(subscriptions, ToJson),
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
}

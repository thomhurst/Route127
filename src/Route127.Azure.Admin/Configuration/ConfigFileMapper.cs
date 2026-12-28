using System.Globalization;
using System.Text.Json;
using System.Xml;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>Turns the <c>UserConfig</c> object of one file into descriptions.</summary>
internal sealed class ConfigFileMapper(ConfigProblems problems, NamespaceTier tier)
{
    // The defaults of the schema. Those of the management API differ.
    private const int DefaultMaxDeliveryCount = 3;
    private static readonly TimeSpan DefaultTimeToLive = TimeSpan.FromHours(1);
    private static readonly TimeSpan DefaultLockDuration = TimeSpan.FromMinutes(1);
    private static readonly TimeSpan DefaultDuplicateDetectionWindow = TimeSpan.FromSeconds(20);

    /// <summary>The path of each queue and topic. They share their names, because the path of an entity does not say which it is.</summary>
    private readonly Dictionary<string, string> _entityPaths = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Returns the content, or null when there is no namespace.</summary>
    public ConfigFile? Map(ConfigObject userConfig)
    {
        var logging = ReadLogging(userConfig);
        if (ReadNamespace(userConfig) is not { } configured)
        {
            return null;
        }

        var name = ReadName(configured);
        List<ConfigFileEntity<QueueDescription>> queues = [];
        foreach (var item in configured.TakeObjects("Queues"))
        {
            queues.Add(new(ReadQueue(item, ReadUniqueName(item, _entityPaths)), item.Path));
        }

        List<ConfigFileEntity<TopicDescription>> topics = [];
        List<ConfigFileSubscription> subscriptions = [];
        foreach (var item in configured.TakeObjects("Topics"))
        {
            var topic = ReadTopic(item, ReadUniqueName(item, _entityPaths));
            topics.Add(new(topic, item.Path));

            Dictionary<string, string> subscriptionPaths = new(StringComparer.OrdinalIgnoreCase);
            foreach (var subscription in item.TakeObjects("Subscriptions"))
            {
                subscriptions.Add(ReadSubscription(subscription, topic.Name, ReadUniqueName(subscription, subscriptionPaths)));
            }
        }

        foreach (var queue in queues)
        {
            CheckTargets(queue);
        }

        foreach (var subscription in subscriptions)
        {
            CheckTargets(subscription);
        }

        return new ConfigFile(name, logging, topics, Sort(queues), subscriptions);
    }

    private ConfigFileLogging ReadLogging(ConfigObject userConfig)
    {
        var logging = userConfig.TakeObject("Logging");
        if (logging?.TakeText("Type") is not { } type)
        {
            return ConfigFileLogging.Console;
        }

        switch (type.Replace(" ", "", StringComparison.Ordinal).ToUpperInvariant())
        {
            case "CONSOLE":
                return ConfigFileLogging.Console;
            case "FILE":
                return ConfigFileLogging.File;
            case "FILE,CONSOLE" or "CONSOLE,FILE":
                return ConfigFileLogging.File | ConfigFileLogging.Console;
            default:
                problems.AddWarning(
                    logging.PathOf("Type"),
                    $"{ConfigText.Quote(type)} is not known, so Console is used. Use File, Console or \"File,Console\".");

                return ConfigFileLogging.Console;
        }
    }

    private ConfigObject? ReadNamespace(ConfigObject userConfig)
    {
        const string Name = "Namespaces";
        var path = userConfig.PathOf(Name);
        var value = userConfig.Take(Name);
        if (value is { ValueKind: not JsonValueKind.Array } other)
        {
            ConfigObject.AddNotAllowed(problems, path, other, "Use an array with one namespace.");

            return null;
        }

        var count = value?.GetArrayLength() ?? 0;
        if (count != 1)
        {
            // The others have to be removed, so their errors do not matter.
            problems.AddError(path, $"The number of namespaces is {count}, but it must be 1.");
            if (count == 0)
            {
                return null;
            }
        }

        var first = value!.Value[0];
        if (first.ValueKind == JsonValueKind.Object)
        {
            return new ConfigObject(first, $"{path}[0]", problems);
        }

        ConfigObject.AddNotAllowed(problems, $"{path}[0]", first, "Use an object.");

        return null;
    }

    private QueueDescription ReadQueue(ConfigObject item, string name)
    {
        var properties = ReadProperties(item);

        return ReadReceivable(properties, new QueueDescription(name)) with
        {
            RequiresDuplicateDetection = properties.TakeBoolean("RequiresDuplicateDetection") ?? false,
            DuplicateDetectionHistoryTimeWindow =
                ReadDuration(properties, "DuplicateDetectionHistoryTimeWindow") ?? DefaultDuplicateDetectionWindow,
            MaxMessageSizeInKilobytes = ReadMessageSize(properties),
        };
    }

    private TopicDescription ReadTopic(ConfigObject item, string name)
    {
        var properties = ReadProperties(item);

        return new TopicDescription(name)
        {
            Origin = EntityOrigin.Configuration,
            DefaultMessageTimeToLive = ReadDuration(properties, "DefaultMessageTimeToLive") ?? DefaultTimeToLive,
            RequiresDuplicateDetection = properties.TakeBoolean("RequiresDuplicateDetection") ?? false,
            DuplicateDetectionHistoryTimeWindow =
                ReadDuration(properties, "DuplicateDetectionHistoryTimeWindow") ?? DefaultDuplicateDetectionWindow,
            MaxMessageSizeInKilobytes = ReadMessageSize(properties),
        };
    }

    /// <summary>Reads the size limit of one message. In the Standard tier, it stays unread, so that it gives a warning.</summary>
    private long? ReadMessageSize(ConfigObject properties) =>
        tier == NamespaceTier.Premium ? ReadCount(properties, "MaxMessageSizeInKilobytes", tier.GetMaxMessageSizeInKilobytes()) : null;

    private ConfigFileSubscription ReadSubscription(ConfigObject item, string topicName, string name)
    {
        var description = ReadReceivable(ReadProperties(item), new SubscriptionDescription(topicName, name));
        var items = item.TakeObjects("Rules");
        if (items.Count == 0)
        {
            return new(description, item.Path, [new(new RuleDescription("$Default", new TrueFilter()), item.Path)]);
        }

        List<ConfigFileRule> rules = [];
        Dictionary<string, string> rulePaths = new(StringComparer.OrdinalIgnoreCase);
        foreach (var rule in items)
        {
            var ruleName = ReadUniqueName(rule, rulePaths);
            if (rule.TakeObject("Properties") is not { } properties)
            {
                continue;
            }

            // Read the action first, so that its errors are found when the filter is refused.
            var action = ReadAction(properties);
            if (ReadFilter(properties) is { } filter)
            {
                rules.Add(new(new RuleDescription(ruleName, filter, action), rule.Path));
            }
        }

        return new(description, item.Path, rules);
    }

    private T ReadReceivable<T>(ConfigObject properties, T entity)
        where T : ReceivableDescription => entity with
    {
        Origin = EntityOrigin.Configuration,
        DefaultMessageTimeToLive = ReadDuration(properties, "DefaultMessageTimeToLive") ?? DefaultTimeToLive,
        LockDuration = ReadDuration(properties, "LockDuration") ?? DefaultLockDuration,
        MaxDeliveryCount = ReadCount(properties, "MaxDeliveryCount") ?? DefaultMaxDeliveryCount,
        RequiresSession = properties.TakeBoolean("RequiresSession") ?? false,
        DeadLetteringOnMessageExpiration = properties.TakeBoolean("DeadLetteringOnMessageExpiration") ?? false,
        ForwardTo = ReadTarget(properties, nameof(entity.ForwardTo)),
        ForwardDeadLetteredMessagesTo = ReadTarget(properties, nameof(entity.ForwardDeadLetteredMessagesTo)),
    };

    private RuleFilter? ReadFilter(ConfigObject properties)
    {
        const string Correlation = "CorrelationFilter";
        const string Sql = "SqlFilter";
        const string Allowed = "Use one of these: Correlation, Sql.";

        var errors = problems.Errors.Count;
        properties.Take("RequiresPreprocessing");
        var type = properties.TakeText("FilterType");
        if (string.Equals(type, "Sql", StringComparison.OrdinalIgnoreCase))
        {
            // .NET Aspire writes a correlation filter for every rule.
            properties.Take(Correlation);

            return ReadSqlFilter(properties.TakeObject(Sql));
        }

        if (string.Equals(type, "Correlation", StringComparison.OrdinalIgnoreCase))
        {
            if (properties.Take(Sql) is not null)
            {
                problems.AddWarning(properties.PathOf(Sql), "This filter is ignored, because FilterType is Correlation.");
            }

            return ReadCorrelationFilter(properties.TakeObject(Correlation));
        }

        // Without a filter type nobody can say whether these are right, but they are not unknown.
        properties.Take(Correlation);
        properties.Take(Sql);
        if (problems.Errors.Count == errors)
        {
            problems.AddError(
                properties.PathOf("FilterType"),
                type is null ? $"The filter type is missing. {Allowed}" : $"{ConfigText.Quote(type)} is not allowed. {Allowed}");
        }

        return null;
    }

    private SqlFilter? ReadSqlFilter(ConfigObject? filter)
    {
        const string Name = "SqlExpression";
        if (filter is null)
        {
            return null;
        }

        var errors = problems.Errors.Count;
        filter.Take("RequiresPreprocessing");
        var expression = filter.TakeText(Name);
        if (!string.IsNullOrEmpty(expression))
        {
            return new SqlFilter(expression);
        }

        if (problems.Errors.Count == errors)
        {
            problems.AddError(filter.PathOf(Name), "SqlExpression is missing. A rule with the filter type Sql needs it.");
        }

        return null;
    }

    private CorrelationFilter? ReadCorrelationFilter(ConfigObject? filter)
    {
        if (filter is null)
        {
            return null;
        }

        var errors = problems.Errors.Count;
        filter.Take("RequiresPreprocessing");
        var result = new CorrelationFilter
        {
            ContentType = filter.TakeText("ContentType"),
            CorrelationId = filter.TakeText("CorrelationId"),
            Label = filter.TakeText("Label"),
            MessageId = filter.TakeText("MessageId"),
            ReplyTo = filter.TakeText("ReplyTo"),
            ReplyToSessionId = filter.TakeText("ReplyToSessionId"),
            SessionId = filter.TakeText("SessionId"),
            To = filter.TakeText("To"),
            Properties = ReadConditions(filter),
        };
        if (result != new CorrelationFilter())
        {
            return result;
        }

        if (problems.Errors.Count == errors)
        {
            problems.AddError(
                filter.Path,
                "The filter has no condition. Set at least one of ContentType, CorrelationId, Label, MessageId, ReplyTo, "
                    + "ReplyToSessionId, SessionId, To and Properties.");
        }

        return null;
    }

    /// <summary>Returns the application properties of a correlation filter, or null when there are none.</summary>
    private Dictionary<string, PropertyValue>? ReadConditions(ConfigObject filter)
    {
        const string Name = "Properties";
        if (filter.Take(Name) is not { } value)
        {
            return null;
        }

        var path = filter.PathOf(Name);
        if (value.ValueKind != JsonValueKind.Object)
        {
            ConfigObject.AddNotAllowed(problems, path, value, "Use an object.");

            return null;
        }

        // These names belong to the user, so none is unknown and their case is kept.
        Dictionary<string, JsonElement> values = new(StringComparer.Ordinal);
        foreach (var (name, property) in ConfigObject.EnumerateProperties(value, path, problems))
        {
            if (!values.TryAdd(name, property))
            {
                ConfigObject.WarnAboutRepetition(problems, ConfigText.Append(path, name));
                values[name] = property;
            }
        }

        Dictionary<string, PropertyValue> conditions = new(values.Count, StringComparer.Ordinal);
        foreach (var (name, property) in values)
        {
            if (ReadCondition(property, ConfigText.Append(path, name)) is { } condition)
            {
                conditions.Add(name, condition);
            }
        }

        return conditions.Count == 0 ? null : conditions;
    }

    private PropertyValue? ReadCondition(JsonElement value, string path)
    {
        switch (value.ValueKind)
        {
            case JsonValueKind.String:
                return ConfigObject.ToText(value, path, problems) is { } text ? PropertyValue.FromString(text) : null;
            case JsonValueKind.True or JsonValueKind.False:
                return PropertyValue.FromBoolean(value.GetBoolean());
            case JsonValueKind.Number when value.TryGetInt64(out var integer):
                return PropertyValue.FromInt64(integer);

            // A whole number that does not fit would lose digits as a double, and then never match.
            case JsonValueKind.Number when value.GetRawText().AsSpan().ContainsAny('.', 'e', 'E')
                && value.TryGetDouble(out var number) && double.IsFinite(number):
                return PropertyValue.FromDouble(number);
            default:
                ConfigObject.AddNotAllowed(
                    problems, path, value, "Use a string, true, false, a 64-bit integer or a double.");

                return null;
        }
    }

    private RuleAction? ReadAction(ConfigObject properties)
    {
        const string Name = "SqlExpression";
        if (properties.Take("Action") is not { } value)
        {
            return null;
        }

        var path = properties.PathOf("Action");
        if (value.ValueKind != JsonValueKind.Object)
        {
            ConfigObject.AddNotAllowed(problems, path, value, "Use an object.");

            return null;
        }

        var errors = problems.Errors.Count;
        var action = new ConfigObject(value, path, problems);
        action.Take("RequiresPreprocessing");
        var expression = action.TakeText(Name);
        if (!string.IsNullOrEmpty(expression))
        {
            return new RuleAction(expression);
        }

        if (problems.Errors.Count == errors)
        {
            problems.AddWarning(path, "This action is ignored, because it has no SqlExpression.");
        }

        return null;
    }

    private ConfigObject ReadProperties(ConfigObject item) =>
        item.TakeObject("Properties") ?? new ConfigObject(item.PathOf("Properties"), problems);

    private string ReadName(ConfigObject item)
    {
        var errors = problems.Errors.Count;
        var name = item.TakeText("Name");
        if (string.IsNullOrEmpty(name) && problems.Errors.Count == errors)
        {
            problems.AddError(item.PathOf("Name"), "The name is missing.");
        }

        return name ?? "";
    }

    private string ReadUniqueName(ConfigObject item, Dictionary<string, string> paths)
    {
        var name = ReadName(item);
        if (name.Length > 0 && !paths.TryAdd(name, item.Path))
        {
            problems.AddError(
                item.PathOf("Name"),
                $"{ConfigText.Quote(name)} is already the name of {paths[name]}. Names that differ only in case are the same, "
                    + "and a queue and a topic cannot share a name.");
        }

        return name;
    }

    private TimeSpan? ReadDuration(ConfigObject properties, string name)
    {
        if (properties.Take(name) is not { } value)
        {
            return null;
        }

        if (value.ValueKind == JsonValueKind.String)
        {
            try
            {
                return XmlConvert.ToTimeSpan(value.GetString()!);
            }
            catch (Exception exception) when (exception is FormatException or OverflowException or InvalidOperationException)
            {
                // Not a duration, too long, or not valid Unicode.
            }
        }

        ConfigObject.AddNotAllowed(
            problems, properties.PathOf(name), value,
            "Use an ISO 8601 duration of at most P10675199DT2H48M5.4775807S, such as PT30S, PT1M or P14D.");

        return null;
    }

    private int? ReadCount(ConfigObject properties, string name, long maximum = int.MaxValue)
    {
        if (properties.Take(name) is not { } value)
        {
            return null;
        }

        if (value.ValueKind == JsonValueKind.Number && value.TryGetInt32(out var count))
        {
            return count;
        }

        ConfigObject.AddNotAllowed(problems, properties.PathOf(name), value, string.Create(CultureInfo.InvariantCulture, $"Use a whole number from 1 to {maximum}."));

        return null;
    }

    private static string? ReadTarget(ConfigObject properties, string name) =>
        properties.TakeText(name) is { Length: > 0 } target ? target : null;

    private void CheckTargets<T>(ConfigFileEntity<T> entity)
        where T : ReceivableDescription
    {
        Check(nameof(entity.Description.ForwardTo), entity.Description.ForwardTo);
        Check(nameof(entity.Description.ForwardDeadLetteredMessagesTo), entity.Description.ForwardDeadLetteredMessagesTo);

        void Check(string property, string? target)
        {
            if (target is not null && !_entityPaths.ContainsKey(target))
            {
                problems.AddError(
                    entity.GetPath(property), $"{ConfigText.Quote(target)} is not the name of a queue or topic in this file.");
            }
        }
    }

    /// <summary>
    /// Puts the targets of each queue before it, and adds an error for each circle. Topics do not matter: they forward to
    /// nothing, so they can all be created first. A subscription cannot be a target.
    /// </summary>
    private List<ConfigFileEntity<QueueDescription>> Sort(List<ConfigFileEntity<QueueDescription>> queues)
    {
        Dictionary<string, int> positions = new(StringComparer.OrdinalIgnoreCase);
        for (var i = 0; i < queues.Count; i++)
        {
            positions.TryAdd(queues[i].Description.Name, i);
        }

        List<int>[] targets = [.. queues.Select(queue => GetTargets(queue.Description))];
        var (order, circles) = ForwardingOrder.Sort(targets);
        foreach (var circle in circles)
        {
            var first = queues[circle[0]];
            var property = first.Description.ForwardTo is { } target
                && positions.TryGetValue(target, out var position) && circle.Contains(position)
                    ? nameof(first.Description.ForwardTo)
                    : nameof(first.Description.ForwardDeadLetteredMessagesTo);
            var names = string.Join(", ", circle.Select(item => ConfigText.Quote(queues[item].Description.Name)));
            problems.AddError(
                first.GetPath(property), $"Queues cannot forward to each other or themselves in a circle: {names}.");
        }

        return [.. order.Select(item => queues[item])];

        List<int> GetTargets(QueueDescription queue)
        {
            List<int> result = [];
            foreach (var target in (ReadOnlySpan<string?>)[queue.ForwardTo, queue.ForwardDeadLetteredMessagesTo])
            {
                if (target is not null && positions.TryGetValue(target, out var position))
                {
                    result.Add(position);
                }
            }

            return result;
        }
    }
}

using System.Collections.ObjectModel;
using System.Globalization;
using System.Text;

namespace Route127.Azure.Broker;

/// <summary>A value of a description that was refused.</summary>
/// <param name="Property">
/// The name of the property in the description, for example <c>LockDuration</c>. For a value of an authorization rule it has
/// the position of the rule, for example <c>AuthorizationRules[0].Rights</c>.
/// </param>
/// <param name="Error">The reason. Its detail is the text of Azure Service Bus where that is known.</param>
/// <param name="Range">The allowed range, when the value is a number or duration outside it. Otherwise null.</param>
public readonly record struct EntityPropertyError(string Property, BrokerError Error, EntityValueRange? Range = null);

/// <summary>A refused value and the range that it is outside of. All three have the type of the property.</summary>
/// <param name="Value">The refused value.</param>
/// <param name="Minimum">The lowest allowed value.</param>
/// <param name="Maximum">The highest allowed value.</param>
public sealed record EntityValueRange(object Value, object Minimum, object Maximum);

/// <summary>Checks the values of descriptions. Called by the namespace manager and the configuration loader.</summary>
/// <remarks>
/// Pure functions, so any thread can call them. Each returns every refused value, at most one error for each property and the
/// name first, or an empty list. A value of null is not supplied and never refused. Checks that need other entities, such as
/// whether a name is free or a topic or forwarding target exists, belong to <see cref="INamespaceManager"/>.
/// </remarks>
public static class EntityValidation
{
    /// <summary>The largest size limit of one message that an entity can have.</summary>
    internal const long MaxMessageSizeInKilobytes = 1024;

    private const int MaxEntityNameLength = 260;
    private const int MaxSubscriptionOrRuleNameLength = 50;
    private const int MaxAuthorizationRules = 12;
    private const int MaxRights = 3;
    private const int MaxKeyNameLength = 256;
    private const int MaxKeyLength = 256;
    private const int MaxUserMetadataLength = 1024;
    private const int MaxExpressionLength = 1024;

    // The documented limits for the properties of a message, in bytes. The service documents none for the values in a rule, but a
    // filter that compares more than a message can have would never match.
    // https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
    private const int MaxRuleValueSize = 32 * 1024;
    private const int MaxRuleValuesSize = 64 * 1024;
    private const string DefaultRuleName = "$Default";
    private const string LearnMore = "To know more visit https://aka.ms/sbResourceMgrExceptions. ";

    /// <summary>Checks a new queue.</summary>
    public static IReadOnlyList<EntityPropertyError> Validate(QueueDescription queue)
    {
        var errors = new Errors();
        CheckName(ref errors, nameof(queue.Name), queue.Name, MaxEntityNameLength, isPath: true);
        CheckValues(ref errors, queue);

        return errors.ToResult();
    }

    /// <summary>Checks a new topic.</summary>
    public static IReadOnlyList<EntityPropertyError> Validate(TopicDescription topic)
    {
        var errors = new Errors();
        CheckName(ref errors, nameof(topic.Name), topic.Name, MaxEntityNameLength, isPath: true);
        CheckValues(ref errors, topic);

        return errors.ToResult();
    }

    /// <summary>Checks a new subscription. Does not check the name of its topic, which has to exist already.</summary>
    public static IReadOnlyList<EntityPropertyError> Validate(SubscriptionDescription subscription)
    {
        var errors = new Errors();
        CheckName(ref errors, nameof(subscription.Name), subscription.Name, MaxSubscriptionOrRuleNameLength, isPath: false);
        CheckReceivable(ref errors, subscription);

        return errors.ToResult();
    }

    /// <summary>
    /// Checks a new or changed rule. Whether its expressions can be compiled is for <see cref="IRuleCompiler"/> to say.
    /// </summary>
    public static IReadOnlyList<EntityPropertyError> Validate(RuleDescription rule)
    {
        var errors = new Errors();
        if (!string.Equals(rule.Name, DefaultRuleName, StringComparison.OrdinalIgnoreCase))
        {
            CheckName(ref errors, nameof(rule.Name), rule.Name, MaxSubscriptionOrRuleNameLength, isPath: false);
        }

        if (rule.Filter is SqlFilter filter)
        {
            CheckStatement(ref errors, nameof(rule.Filter), filter.Expression, filter.Parameters);
        }
        else if (rule.Filter is CorrelationFilter correlation)
        {
            CheckRuleValues(
                ref errors, nameof(rule.Filter), correlation.Properties,
                [
                    correlation.CorrelationId, correlation.MessageId, correlation.To, correlation.ReplyTo, correlation.Label,
                    correlation.SessionId, correlation.ReplyToSessionId, correlation.ContentType,
                ]);
        }

        if (rule.Action is { } action)
        {
            CheckStatement(ref errors, nameof(rule.Action), action.SqlExpression, action.Parameters);
        }

        return errors.ToResult();
    }

    /// <summary>Checks a change of a queue. The names are not compared.</summary>
    /// <param name="update">The request.</param>
    /// <param name="current">The queue as it is, with every value set.</param>
    public static IReadOnlyList<EntityPropertyError> ValidateUpdate(QueueDescription update, QueueDescription current)
    {
        var errors = new Errors();
        CheckValues(ref errors, update);
        CheckSessionUnchanged(ref errors, update, current, "Queue");
        CheckDuplicateDetectionUnchanged(ref errors, update.RequiresDuplicateDetection, current.RequiresDuplicateDetection);
        CheckPartitioningUnchanged(ref errors, update.EnablePartitioning, current.EnablePartitioning);

        return errors.ToResult();
    }

    /// <summary>Checks a change of a topic. The names are not compared.</summary>
    /// <param name="update">The request.</param>
    /// <param name="current">The topic as it is, with every value set.</param>
    public static IReadOnlyList<EntityPropertyError> ValidateUpdate(TopicDescription update, TopicDescription current)
    {
        var errors = new Errors();
        CheckValues(ref errors, update);
        CheckDuplicateDetectionUnchanged(ref errors, update.RequiresDuplicateDetection, current.RequiresDuplicateDetection);
        CheckPartitioningUnchanged(ref errors, update.EnablePartitioning, current.EnablePartitioning);

        return errors.ToResult();
    }

    /// <summary>Checks a change of a subscription. The names are not compared.</summary>
    /// <param name="update">The request.</param>
    /// <param name="current">The subscription as it is, with every value set.</param>
    public static IReadOnlyList<EntityPropertyError> ValidateUpdate(SubscriptionDescription update, SubscriptionDescription current)
    {
        var errors = new Errors();
        CheckReceivable(ref errors, update);
        CheckSessionUnchanged(ref errors, update, current, "Subscription");

        return errors.ToResult();
    }

    private static void CheckValues(ref Errors errors, QueueDescription queue)
    {
        CheckReceivable(ref errors, queue);
        CheckAuthorizationRules(ref errors, queue.AuthorizationRules);
        CheckStorage(
            ref errors, queue.Origin, queue.MaxSizeInMegabytes, queue.MaxMessageSizeInKilobytes,
            queue.DuplicateDetectionHistoryTimeWindow, queue.EnablePartitioning);
    }

    private static void CheckValues(ref Errors errors, TopicDescription topic)
    {
        CheckCommon(ref errors, topic);
        CheckAuthorizationRules(ref errors, topic.AuthorizationRules);
        CheckStorage(
            ref errors, topic.Origin, topic.MaxSizeInMegabytes, topic.MaxMessageSizeInKilobytes,
            topic.DuplicateDetectionHistoryTimeWindow, topic.EnablePartitioning);
    }

    private static void CheckCommon(ref Errors errors, EntityDescription entity)
    {
        CheckRange(
            ref errors, nameof(entity.DefaultMessageTimeToLive), entity.DefaultMessageTimeToLive,
            TimeSpan.FromSeconds(1), TimeSpan.MaxValue);
        CheckRange(
            ref errors, nameof(entity.AutoDeleteOnIdle), entity.AutoDeleteOnIdle, TimeSpan.FromMinutes(5), TimeSpan.MaxValue);
        CheckLength(ref errors, nameof(entity.UserMetadata), entity.UserMetadata, MaxUserMetadataLength);

        if (entity.Status is not (null or "Active" or "Disabled" or "SendDisabled" or "ReceiveDisabled"))
        {
            errors.Add(nameof(entity.Status), BrokerErrorCode.InvalidArgument, WithValue(
                "The value supplied must be one of the following values: Active;Disabled;SendDisabled;ReceiveDisabled.",
                nameof(entity.Status), entity.Status));
        }
    }

    private static void CheckReceivable(ref Errors errors, ReceivableDescription entity)
    {
        CheckCommon(ref errors, entity);

        var minLockDuration = TimeSpan.FromSeconds(5);
        var maxLockDuration = TimeSpan.FromMinutes(5);
        if (entity.LockDuration > maxLockDuration)
        {
            errors.Add(nameof(entity.LockDuration), BrokerErrorCode.ArgumentOutOfRange, WithValue(
                "The supplied lock time exceeds the allowed maximum of '5' minutes. " + LearnMore,
                nameof(entity.LockDuration), entity.LockDuration.Value),
                new EntityValueRange(entity.LockDuration.Value, minLockDuration, maxLockDuration));
        }
        else
        {
            CheckRange(ref errors, nameof(entity.LockDuration), entity.LockDuration, minLockDuration, maxLockDuration);
        }

        CheckRange(ref errors, nameof(entity.MaxDeliveryCount), entity.MaxDeliveryCount, 1, int.MaxValue);
        CheckForwardingTarget(ref errors, nameof(entity.ForwardTo), entity.ForwardTo);
        CheckForwardingTarget(ref errors, nameof(entity.ForwardDeadLetteredMessagesTo), entity.ForwardDeadLetteredMessagesTo);

        // Of the receivable entities, only a queue can have them. Accepting them on a subscription would drop them silently.
        if (entity is SubscriptionDescription { AuthorizationRules.Count: > 0 })
        {
            errors.Add(
                nameof(entity.AuthorizationRules), BrokerErrorCode.InvalidArgument,
                "A subscription cannot have authorization rules.\r\nParameter name: AuthorizationRules");
        }
    }

    /// <summary>Checks the values that a queue and a topic have in common, but that are declared on each.</summary>
    private static void CheckStorage(
        ref Errors errors, EntityOrigin origin, long? maxSizeInMegabytes, long? maxMessageSizeInKilobytes,
        TimeSpan? duplicateDetectionWindow, bool? enablePartitioning)
    {
        // The schema of the configuration file allows a shorter window than the service.
        CheckRange(
            ref errors, nameof(QueueDescription.DuplicateDetectionHistoryTimeWindow), duplicateDetectionWindow,
            TimeSpan.FromSeconds(origin == EntityOrigin.Configuration ? 5 : 20), TimeSpan.FromDays(7));

        if (maxSizeInMegabytes is not (null or 1024 or 2048 or 3072 or 4096 or 5120))
        {
            errors.Add(nameof(QueueDescription.MaxSizeInMegabytes), BrokerErrorCode.InvalidArgument, Invariant(
                $"The specified value {maxSizeInMegabytes} is invalid. The property `MaxSizeInMegabytes` must be one of the following values: 1024;2048;3072;4096;5120. "));
        }

        if (maxMessageSizeInKilobytes > MaxMessageSizeInKilobytes)
        {
            errors.Add(nameof(QueueDescription.MaxMessageSizeInKilobytes), BrokerErrorCode.NotSupported, WithValue(
                Invariant($"Messages larger than {MaxMessageSizeInKilobytes} kilobytes are not supported by Route127. The value supplied must be between 1 and {MaxMessageSizeInKilobytes}."),
                nameof(QueueDescription.MaxMessageSizeInKilobytes), maxMessageSizeInKilobytes.Value));
        }
        else
        {
            CheckRange(
                ref errors, nameof(QueueDescription.MaxMessageSizeInKilobytes), maxMessageSizeInKilobytes,
                1, MaxMessageSizeInKilobytes);
        }

        if (enablePartitioning is true)
        {
            errors.Add(
                nameof(QueueDescription.EnablePartitioning), BrokerErrorCode.NotSupported,
                "Partitioned entities are not supported by Route127.");
        }
    }

    private static void CheckAuthorizationRules(ref Errors errors, IReadOnlyList<AuthorizationRule>? rules)
    {
        // Too many are not checked one by one, so that the number of errors does not grow with the request.
        if (rules is null || IsTooMany(ref errors, nameof(EntityDescription.AuthorizationRules), rules.Count, MaxAuthorizationRules))
        {
            return;
        }

        for (var i = 0; i < rules.Count; i++)
        {
            var rule = rules[i];
            var prefix = Invariant($"{nameof(EntityDescription.AuthorizationRules)}[{i}].");
            var keyName = prefix + nameof(rule.KeyName);
            if (string.IsNullOrEmpty(rule.KeyName))
            {
                AddEmpty(ref errors, keyName);
            }
            else
            {
                CheckLength(ref errors, keyName, rule.KeyName, MaxKeyNameLength);
            }

            CheckLength(ref errors, prefix + nameof(rule.PrimaryKey), rule.PrimaryKey, MaxKeyLength);
            CheckLength(ref errors, prefix + nameof(rule.SecondaryKey), rule.SecondaryKey, MaxKeyLength);
            CheckRights(ref errors, prefix + nameof(rule.Rights), rule.Rights);
        }
    }

    private static void CheckRights(ref Errors errors, string property, IReadOnlyList<string> rights)
    {
        if (IsTooMany(ref errors, property, rights.Count, MaxRights))
        {
            return;
        }

        foreach (var right in rights)
        {
            if (right is not ("Manage" or "Send" or "Listen"))
            {
                errors.Add(property, BrokerErrorCode.InvalidArgument, WithValue(
                    "The value supplied must be one of the following values: Manage;Send;Listen.", property, right));
                return;
            }
        }
    }

    private static void CheckForwardingTarget(ref Errors errors, string property, string? value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return;
        }

        if (EntityPath.TryGetForwardingTarget(value, out var name))
        {
            CheckName(ref errors, property, name, MaxEntityNameLength, isPath: true);
        }
        else
        {
            errors.Add(property, BrokerErrorCode.InvalidArgument, WithValue(
                "The value supplied must be the name of a queue or topic, or a valid absolute URI.", property, value));
        }
    }

    /// <summary>Checks a name.</summary>
    /// <param name="errors">Receives the error.</param>
    /// <param name="property">The property that holds the name.</param>
    /// <param name="name">The name.</param>
    /// <param name="maxLength">The largest number of characters.</param>
    /// <param name="isPath">Whether the name can have several segments with <c>/</c> between them.</param>
    private static void CheckName(ref Errors errors, string property, string? name, int maxLength, bool isPath)
    {
        if (string.IsNullOrEmpty(name))
        {
            AddEmpty(ref errors, property);
            return;
        }

        if (name.Length > maxLength)
        {
            CheckLength(ref errors, property, name, maxLength);
            return;
        }

        foreach (var c in name)
        {
            if (c is '@' or '?' or '#' or '*' or '\\' || char.IsControl(c) || (c == '/' && !isPath))
            {
                errors.Add(
                    property, BrokerErrorCode.InvalidArgument,
                    $"'{name}' contains characters that aren't allowed by Service Bus. Entity segments can contain only letters, numbers, periods(.), hyphens(-), and underscores(_). ");
                return;
            }
        }

        Rune.DecodeFromUtf16(name, out var first, out _);
        var problem = !Rune.IsLetterOrDigit(first) ? "The value supplied must start with a letter or a digit."
            : EntityPath.HasEmptySegment(name) ? "The value supplied must not end with '/' or have two '/' in a row."
            : EntityPath.HasReservedSegment(name) ? "The value supplied must not have 'Subscriptions' or a name that starts with '$' after a '/', because these are reserved."
            : null;
        if (problem is not null)
        {
            errors.Add(property, BrokerErrorCode.InvalidArgument, WithValue(problem, property, name));
        }
    }

    private static void CheckStatement(
        ref Errors errors, string property, string expression, IReadOnlyDictionary<string, PropertyValue>? parameters)
    {
        // One error for each property, so the parameters of an expression that is refused anyway do not matter.
        if (expression?.Length > MaxExpressionLength)
        {
            CheckLength(ref errors, property, expression, MaxExpressionLength);
        }
        else
        {
            CheckRuleValues(ref errors, property, parameters, []);
        }
    }

    /// <summary>Checks the size of the values that a rule compares or sets, because the broker keeps them.</summary>
    /// <param name="errors">Receives the error.</param>
    /// <param name="property">The property of the rule that holds the values.</param>
    /// <param name="named">The values that have a name. The name counts in the total, as it does in a message.</param>
    /// <param name="system">The values of system properties, or null for those that are not used.</param>
    private static void CheckRuleValues(
        ref Errors errors, string property, IReadOnlyDictionary<string, PropertyValue>? named, ReadOnlySpan<string?> system)
    {
        var largest = 0;
        var total = 0L;
        foreach (var value in system)
        {
            var size = value is null ? 0 : Encoding.UTF8.GetByteCount(value);
            largest = Math.Max(largest, size);
            total += size;
        }

        foreach (var (name, value) in named ?? ReadOnlyDictionary<string, PropertyValue>.Empty)
        {
            // Every value that is not text or bytes counts as 8 bytes, so that many small ones reach the limit too.
            var size = value.Reference switch
            {
                string text => Encoding.UTF8.GetByteCount(text),
                byte[] bytes => bytes.Length,
                _ => sizeof(long),
            };
            largest = Math.Max(largest, size);
            total += Encoding.UTF8.GetByteCount(name) + size;
        }

        // The error does not repeat the values, because they can be very long.
        if (largest > MaxRuleValueSize)
        {
            errors.Add(property, BrokerErrorCode.ArgumentOutOfRange, Invariant(
                $"Each value in a rule must have at most {MaxRuleValueSize} bytes.\r\nParameter name: {property}\r\nActual size was {largest}."));
        }
        else if (total > MaxRuleValuesSize)
        {
            errors.Add(property, BrokerErrorCode.ArgumentOutOfRange, Invariant(
                $"The names and values in a rule must have at most {MaxRuleValuesSize} bytes together.\r\nParameter name: {property}\r\nActual size was {total}."));
        }
    }

    private static void CheckSessionUnchanged(
        ref Errors errors, ReceivableDescription update, ReceivableDescription current, string kind)
    {
        if (IsChanged(update.RequiresSession, current.RequiresSession))
        {
            errors.Add(
                nameof(update.RequiresSession), BrokerErrorCode.InvalidArgument,
                $"The value for the RequiresSession property of an existing {kind} cannot be changed. {LearnMore}. ");
        }
    }

    private static void CheckDuplicateDetectionUnchanged(ref Errors errors, bool? update, bool? current)
    {
        if (IsChanged(update, current))
        {
            errors.Add(
                nameof(QueueDescription.RequiresDuplicateDetection), BrokerErrorCode.InvalidArgument,
                "The value for the 'requiresDuplicateDetection' property of an existing Queue(or Topic) can't be changed. ");
        }
    }

    private static void CheckPartitioningUnchanged(ref Errors errors, bool? update, bool? current)
    {
        // CheckStorage has already refused true.
        if (update is false && IsChanged(update, current))
        {
            errors.Add(
                nameof(QueueDescription.EnablePartitioning), BrokerErrorCode.InvalidArgument,
                "Partitioning can't be changed for Queue/Topic.");
        }
    }

    private static bool IsChanged(bool? update, bool? current) => update is { } value && value != (current ?? false);

    private static void CheckRange<T>(ref Errors errors, string property, T? value, T minimum, T maximum)
        where T : struct, IComparable<T>
    {
        if (value is { } actual && (actual.CompareTo(minimum) < 0 || actual.CompareTo(maximum) > 0))
        {
            errors.Add(property, BrokerErrorCode.ArgumentOutOfRange, WithValue(
                Invariant($"The value supplied must be between {minimum} and {maximum}."), property, actual),
                new EntityValueRange(actual, minimum, maximum));
        }
    }

    /// <summary>Checks a length. The error does not repeat the value, because that can be very long.</summary>
    private static void CheckLength(ref Errors errors, string property, string? value, int maximum)
    {
        if (value?.Length > maximum)
        {
            errors.Add(property, BrokerErrorCode.ArgumentOutOfRange, Invariant(
                $"The value supplied must have at most {maximum} characters.\r\nParameter name: {property}\r\nActual length was {value.Length}."));
        }
    }

    /// <summary>Checks the number of items. Returns true, and adds an error, when there are too many.</summary>
    private static bool IsTooMany(ref Errors errors, string property, int count, int maximum)
    {
        if (count <= maximum)
        {
            return false;
        }

        errors.Add(property, BrokerErrorCode.ArgumentOutOfRange, Invariant(
            $"The value supplied must have at most {maximum} items.\r\nParameter name: {property}\r\nActual count was {count}."));

        return true;
    }

    private static void AddEmpty(ref Errors errors, string property) =>
        errors.Add(
            property, BrokerErrorCode.InvalidArgument, $"The value supplied must not be empty.\r\nParameter name: {property}");

    private static string WithValue<T>(string text, string property, T value) =>
        Invariant($"{text}\r\nParameter name: {property}\r\nActual value was {value}.");

    private static string Invariant(FormattableString text) => text.ToString(CultureInfo.InvariantCulture);

    /// <summary>Collects errors. Allocates only when there is one.</summary>
    private struct Errors
    {
        private List<EntityPropertyError>? _items;

        public void Add(string property, BrokerErrorCode code, string detail, EntityValueRange? range = null) =>
            (_items ??= []).Add(new EntityPropertyError(property, new BrokerError(code, detail), range));

        public readonly IReadOnlyList<EntityPropertyError> ToResult() => _items ?? (IReadOnlyList<EntityPropertyError>)[];
    }
}

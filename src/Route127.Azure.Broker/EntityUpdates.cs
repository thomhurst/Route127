using System.Security.Cryptography;

namespace Route127.Azure.Broker;

/// <summary>Combines a request to change an entity with the entity as it is.</summary>
/// <remarks>
/// A value of null is not supplied, so the current value stays. An empty forwarding target removes the target. The name keeps
/// the spelling of the creation, and the origin stays that of the creation.
/// </remarks>
internal static class EntityUpdates
{
    private const int KeySize = 32;

    /// <summary>Returns the changed queue, with every value set.</summary>
    public static QueueDescription Merge(QueueDescription update, QueueDescription current) =>
        MergeReceivable(update, current) with
        {
            MaxSizeInMegabytes = update.MaxSizeInMegabytes ?? current.MaxSizeInMegabytes,
            MaxMessageSizeInKilobytes = update.MaxMessageSizeInKilobytes ?? current.MaxMessageSizeInKilobytes,
            RequiresDuplicateDetection = update.RequiresDuplicateDetection ?? current.RequiresDuplicateDetection,
            DuplicateDetectionHistoryTimeWindow = update.DuplicateDetectionHistoryTimeWindow ?? current.DuplicateDetectionHistoryTimeWindow,
            EnablePartitioning = update.EnablePartitioning ?? current.EnablePartitioning,
        };

    /// <summary>Returns the changed topic, with every value set.</summary>
    public static TopicDescription Merge(TopicDescription update, TopicDescription current) =>
        MergeCommon(update, current) with
        {
            MaxSizeInMegabytes = update.MaxSizeInMegabytes ?? current.MaxSizeInMegabytes,
            MaxMessageSizeInKilobytes = update.MaxMessageSizeInKilobytes ?? current.MaxMessageSizeInKilobytes,
            RequiresDuplicateDetection = update.RequiresDuplicateDetection ?? current.RequiresDuplicateDetection,
            DuplicateDetectionHistoryTimeWindow = update.DuplicateDetectionHistoryTimeWindow ?? current.DuplicateDetectionHistoryTimeWindow,
            EnablePartitioning = update.EnablePartitioning ?? current.EnablePartitioning,
            SupportOrdering = update.SupportOrdering ?? current.SupportOrdering,
        };

    /// <summary>Returns the changed subscription, with every value set.</summary>
    public static SubscriptionDescription Merge(SubscriptionDescription update, SubscriptionDescription current) =>
        MergeReceivable(update, current) with
        {
            TopicName = current.TopicName,
            DeadLetteringOnFilterEvaluationExceptions =
                update.DeadLetteringOnFilterEvaluationExceptions ?? current.DeadLetteringOnFilterEvaluationExceptions,
        };

    /// <summary>
    /// Copies access rules and fills their empty keys: with the key that a rule of the same name has now, or else with a
    /// random one.
    /// </summary>
    public static IReadOnlyList<AuthorizationRule>? FillKeys(
        IReadOnlyList<AuthorizationRule>? rules, IReadOnlyList<AuthorizationRule>? current)
    {
        return rules is null ? null : [.. rules.Select(Fill)];

        AuthorizationRule Fill(AuthorizationRule rule)
        {
            var existing = current?.FirstOrDefault(other => other.KeyName == rule.KeyName);

            return rule with
            {
                PrimaryKey = FillKey(rule.PrimaryKey, existing?.PrimaryKey),
                SecondaryKey = FillKey(rule.SecondaryKey, existing?.SecondaryKey),
                Rights = [.. rule.Rights],
            };
        }
    }

    private static string FillKey(string? key, string? current) =>
        !string.IsNullOrEmpty(key) ? key : current ?? Convert.ToBase64String(RandomNumberGenerator.GetBytes(KeySize));

    private static T MergeReceivable<T>(T update, T current)
        where T : ReceivableDescription =>
        (T)(MergeCommon(update, current) with
        {
            LockDuration = update.LockDuration ?? current.LockDuration,
            MaxDeliveryCount = update.MaxDeliveryCount ?? current.MaxDeliveryCount,
            RequiresSession = update.RequiresSession ?? current.RequiresSession,
            DeadLetteringOnMessageExpiration = update.DeadLetteringOnMessageExpiration ?? current.DeadLetteringOnMessageExpiration,
            ForwardTo = MergeTarget(update.ForwardTo, current.ForwardTo),
            ForwardDeadLetteredMessagesTo = MergeTarget(update.ForwardDeadLetteredMessagesTo, current.ForwardDeadLetteredMessagesTo),
        });

    private static T MergeCommon<T>(T update, T current)
        where T : EntityDescription =>
        (T)(update with
        {
            Name = current.Name,
            Origin = current.Origin,
            DefaultMessageTimeToLive = update.DefaultMessageTimeToLive ?? current.DefaultMessageTimeToLive,
            AutoDeleteOnIdle = update.AutoDeleteOnIdle ?? current.AutoDeleteOnIdle,
            EnableBatchedOperations = update.EnableBatchedOperations ?? current.EnableBatchedOperations,
            Status = update.Status ?? current.Status,
            UserMetadata = update.UserMetadata ?? current.UserMetadata,
            AuthorizationRules = FillKeys(update.AuthorizationRules, current.AuthorizationRules) ?? current.AuthorizationRules,
        });

    private static string? MergeTarget(string? update, string? current) => update switch
    {
        null => current,
        "" => null,
        _ => update,
    };
}

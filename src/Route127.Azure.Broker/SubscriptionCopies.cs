namespace Route127.Azure.Broker;

/// <summary>One copy of a message for a subscription.</summary>
/// <param name="Message">The message of the sender, or a new one with the changes of a rule.</param>
/// <param name="SessionId">The session of the copy, which a rule can change, or null.</param>
/// <param name="TimeToLive">The time-to-live of the copy, which a rule can change, or null.</param>
/// <param name="DeadLetterReason">Null for a copy that consumers receive. Otherwise the copy belongs in the dead-letter subqueue.</param>
/// <param name="DeadLetterDescription">The description that goes with the reason. <paramref name="Message"/> has neither.</param>
internal readonly record struct SubscriptionCopy(
    EncodedMessage Message, string? SessionId = null, TimeSpan? TimeToLive = null, string? DeadLetterReason = null,
    string? DeadLetterDescription = null);

/// <summary>Decides which copies of a message a subscription gets. Stores nothing.</summary>
/// <remarks>
/// The copies, their order and the property with the name of the rule:
/// https://learn.microsoft.com/en-us/azure/service-bus-messaging/topic-filters. What that page leaves open is provisional, see
/// https://github.com/thomhurst/Route127/issues/21.
/// </remarks>
internal static class SubscriptionCopies
{
    /// <summary>The application property with the name of the rule, on a copy that a rule changed.</summary>
    public const string RuleNameProperty = "RuleName";

    private const string TimeToLiveProperty = "TimeToLive";

    /// <summary>
    /// Adds the copies to the end of <paramref name="copies"/>: first the unchanged copy, then the changed ones in the order of
    /// the rules, then the one for the dead-letter subqueue.
    /// </summary>
    /// <remarks>Called by the thread that sends or activates, never while a lock is held, because it evaluates rules and rewrites messages.</remarks>
    /// <param name="published">The message of the sender. Its content stays as it was.</param>
    /// <param name="rules">The rules of the subscription, sorted by name.</param>
    /// <param name="deadLetterOnError">
    /// The value of <see cref="SubscriptionDescription.DeadLetteringOnFilterEvaluationExceptions"/>. When false, a rule that fails
    /// counts as not matching.
    /// </param>
    /// <param name="rewriter">Makes the changed copies.</param>
    /// <param name="reservation">
    /// Gets the size of each changed copy as soon as it exists. The caller reserves that of <paramref name="published"/>.
    /// </param>
    /// <param name="copies">Gets the copies. What it already holds stays, so one list can serve many subscriptions.</param>
    /// <returns>False when a changed copy does not fit. The copies are then incomplete.</returns>
    public static bool Add(
        ref PublishedMessage published, ReadOnlySpan<StoredRule> rules, bool deadLetterOnError, IMessageRewriter rewriter,
        ref TopicReservation reservation, List<SubscriptionCopy> copies)
    {
        var start = copies.Count;
        var hasUnchangedCopy = false;
        string? firstError = null;
        foreach (var rule in rules)
        {
            if (rule.MatchesAll)
            {
                hasUnchangedCopy = true;
                continue;
            }

            var name = rule.Description.Name;
            var evaluation = Evaluate(rule, ref published, reservation.IsAccepted);
            var error = evaluation.Error;
            if (evaluation.Outcome == RuleOutcome.Match)
            {
                if (evaluation.Changes is not { } changes)
                {
                    hasUnchangedCopy = true;
                    continue;
                }

                if (TryRewrite(published, changes, name, rewriter, out var changed, out error))
                {
                    if (!reservation.TryAdd(changed.Message.Length, overhead: published.ReserveChunks()))
                    {
                        return false;
                    }

                    copies.Add(changed);
                    continue;
                }
            }
            else if (evaluation.Outcome == RuleOutcome.NoMatch)
            {
                continue;
            }

            if (deadLetterOnError)
            {
                firstError ??= $"Rule '{name}': {error}";
            }
        }

        if (hasUnchangedCopy)
        {
            copies.Insert(start, new SubscriptionCopy(published.Message, published.SessionId, published.TimeToLive));
        }

        if (firstError is not null)
        {
            copies.Add(new SubscriptionCopy(
                published.Message, published.SessionId, DeadLetterReason: DeadLettering.FilterException, DeadLetterDescription: firstError));
        }

        return true;
    }

    /// <summary>Evaluates a rule. An exception is a defect of it, and the caller of a send gets to see that.</summary>
    /// <remarks>
    /// Nobody waits for scheduled messages that become active, and the exception would end the process from a timer. It then
    /// counts as a failure of the rule, which also keeps the copies of the others.
    /// </remarks>
    private static RuleEvaluation Evaluate(StoredRule rule, ref PublishedMessage published, bool isAccepted)
    {
        try
        {
            return rule.Evaluator.Evaluate(published.Properties);
        }
        catch (Exception exception) when (isAccepted)
        {
            return new RuleEvaluation(RuleOutcome.Error, null, exception.Message);
        }
    }

    private static bool TryRewrite(
        in PublishedMessage published, IReadOnlyList<PropertyChange> changes, string ruleName, IMessageRewriter rewriter,
        out SubscriptionCopy changed, out string? error)
    {
        // The name comes last, so that it wins over an action that sets the same property.
        var all = new PropertyChange[changes.Count + 1];
        for (var i = 0; i < changes.Count; i++)
        {
            all[i] = changes[i];
        }

        all[^1] = new PropertyChange(RuleNameProperty, IsSystem: false, IsRemoval: false, PropertyValue.FromString(ruleName));
        try
        {
            // An error when the message would have too many properties.
            var result = rewriter.Apply(published.Message, all);
            if (!result.IsSuccess)
            {
                changed = default;
                error = result.Error.Detail;

                return false;
            }

            var properties = published.Read(result.Value);
            var sessionId = properties.TryGetSystem("SessionId", out var session) ? session.Reference as string : null;
            changed = new SubscriptionCopy(result.Value, sessionId, SetsTimeToLive(changes) ? ReadTimeToLive(properties) : published.TimeToLive);

            // A sender could not have used this id either.
            error = sessionId is null ? null : SessionManager.CheckSend(sessionId).Detail;

            return error is null;
        }
        catch (Exception exception)
        {
            // A defect of the rewriter or the compiled rule. One rule must not cost the others their copies.
            changed = default;
            error = exception.Message;

            return false;
        }
    }

    /// <summary>Whether an action changes the time-to-live.</summary>
    /// <remarks>
    /// The message alone does not tell: one that never expires can still have a value in its header, which the decoder replaces.
    /// </remarks>
    private static bool SetsTimeToLive(IReadOnlyList<PropertyChange> changes)
    {
        // Enumerating the interface would allocate.
        for (var i = 0; i < changes.Count; i++)
        {
            var change = changes[i];
            if (change.IsSystem && string.Equals(change.Name, TimeToLiveProperty, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Returns the time-to-live of a message that did not just come from a client, or null when it has none. The largest
    /// <see cref="TimeSpan"/> means "never", for which a client's message has none either.
    /// </summary>
    internal static TimeSpan? ReadTimeToLive(IMessagePropertyReader properties) =>
        properties.TryGetSystem(TimeToLiveProperty, out var value) && value.Bits != TimeSpan.MaxValue.Ticks
            ? TimeSpan.FromTicks(value.Bits)
            : null;
}

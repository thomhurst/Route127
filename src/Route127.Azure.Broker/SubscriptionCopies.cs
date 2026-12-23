using System.Diagnostics.CodeAnalysis;

namespace Route127.Azure.Broker;

/// <summary>One copy of a message for a subscription.</summary>
/// <param name="Message">The message of the sender, or a new one with the changes of a rule.</param>
/// <param name="DeadLetterReason">Null for a copy that consumers receive. Otherwise the copy belongs in the dead-letter subqueue.</param>
/// <param name="DeadLetterDescription">The description that goes with the reason. <paramref name="Message"/> has neither.</param>
internal readonly record struct SubscriptionCopy(
    EncodedMessage Message, string? DeadLetterReason = null, string? DeadLetterDescription = null);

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

    /// <summary>
    /// Adds the copies to the end of <paramref name="copies"/>: first the unchanged copy, then the changed ones in the order of
    /// the rules, then the one for the dead-letter subqueue.
    /// </summary>
    /// <remarks>Called by the thread that sends, never while a lock is held, because it evaluates rules and rewrites messages.</remarks>
    /// <param name="message">The message of the sender. Stays as it was.</param>
    /// <param name="properties">Reads <paramref name="message"/>. One reader can serve all subscriptions.</param>
    /// <param name="rules">The rules of the subscription, sorted by name.</param>
    /// <param name="deadLetterOnError">
    /// The value of <see cref="SubscriptionDescription.DeadLetteringOnFilterEvaluationExceptions"/>. When false, a rule that fails
    /// counts as not matching.
    /// </param>
    /// <param name="rewriter">Makes the changed copies.</param>
    /// <param name="copies">Gets the copies. What it already holds stays, so one list can serve many subscriptions.</param>
    /// <exception cref="InvalidOperationException">A rule is not compiled.</exception>
    public static void Add(
        EncodedMessage message, IMessagePropertyReader properties, ReadOnlySpan<StoredRule> rules, bool deadLetterOnError,
        IMessageRewriter rewriter, List<SubscriptionCopy> copies)
    {
        var start = copies.Count;
        var hasUnchangedCopy = false;
        string? firstError = null;
        foreach (var rule in rules)
        {
            var name = rule.Description.Name;
            var evaluator = rule.Evaluator ?? throw new InvalidOperationException($"The rule '{name}' is not compiled.");
            var evaluation = evaluator.Evaluate(properties);
            var error = evaluation.Error;
            if (evaluation.Outcome == RuleOutcome.Match)
            {
                if (evaluation.Changes is not { } changes)
                {
                    hasUnchangedCopy = true;
                    continue;
                }

                if (TryRewrite(message, changes, name, rewriter, out var changed, out error))
                {
                    copies.Add(new SubscriptionCopy(changed));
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
            copies.Insert(start, new SubscriptionCopy(message));
        }

        if (firstError is not null)
        {
            copies.Add(new SubscriptionCopy(message, DeadLettering.FilterException, firstError));
        }
    }

    private static bool TryRewrite(
        EncodedMessage message, IReadOnlyList<PropertyChange> changes, string ruleName, IMessageRewriter rewriter,
        [NotNullWhen(true)] out EncodedMessage? changed, out string? error)
    {
        // The name comes last, so that it wins over an action that sets the same property.
        PropertyChange[] all =
        [
            .. changes,
            new PropertyChange(RuleNameProperty, IsSystem: false, IsRemoval: false, PropertyValue.FromString(ruleName)),
        ];
        try
        {
            // An error when the message would have too many properties.
            var result = rewriter.Apply(message, all);
            changed = result.Value;
            error = result.Error.Detail;

            return result.IsSuccess;
        }
        catch (Exception exception)
        {
            // A defect of the rewriter or the compiled rule. One rule must not cost the others their copies.
            changed = null;
            error = exception.Message;

            return false;
        }
    }
}

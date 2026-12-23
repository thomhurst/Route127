namespace Route127.Azure.Admin;

internal enum SubscriptionPathKind
{
    /// <summary><c>/{topic}/Subscriptions</c>.</summary>
    Subscriptions,

    /// <summary><c>/{topic}/Subscriptions/{subscription}</c>.</summary>
    Subscription,

    /// <summary><c>/{topic}/Subscriptions/{subscription}/Rules</c>.</summary>
    Rules,

    /// <summary><c>/{topic}/Subscriptions/{subscription}/Rules/{rule}</c>.</summary>
    Rule,
}

/// <summary>The names in a path below a topic.</summary>
/// <param name="Kind">What the path is for.</param>
/// <param name="Topic">The name of the topic, which can contain <c>/</c>.</param>
/// <param name="Subscription">The name of the subscription. Empty in the path of all subscriptions.</param>
/// <param name="Rule">The name of the rule. Empty unless the path is that of one rule.</param>
internal readonly record struct SubscriptionPath(SubscriptionPathKind Kind, string Topic, string Subscription = "", string Rule = "")
{
    private const string SubscriptionsSegment = "Subscriptions";
    private const string RulesSegment = "Rules";

    /// <summary>The path of the subscription in the broker.</summary>
    public string SubscriptionEntity => $"{Topic}/{SubscriptionsSegment}/{Subscription}";

    /// <summary>Reads a decoded path without its first <c>/</c>. Returns false when it is not below a topic, or lacks a name.</summary>
    public static bool TryParse(string path, out SubscriptionPath result)
    {
        // Only the topic can have more segments, so the fixed parts have their places at the end. The longest form comes first,
        // because a subscription or rule can have the name "Subscriptions" or "Rules".
        var segments = path.Split('/');
        result = segments switch
        {
            // Go lists the rules with a "/" at the end, and the service answers:
            // https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/admin/admin_client_rules.go#L245
            [_, .., var first, var subscription, var second, ""] when IsSubscriptions(first) && IsRules(second) =>
                new(SubscriptionPathKind.Rules, GetTopic(4), subscription),
            [_, .., var first, var subscription, var second, var rule] when IsSubscriptions(first) && IsRules(second) =>
                new(SubscriptionPathKind.Rule, GetTopic(4), subscription, rule),
            [_, .., var first, var subscription, var second] when IsSubscriptions(first) && IsRules(second) =>
                new(SubscriptionPathKind.Rules, GetTopic(3), subscription),
            [_, .., var first, var subscription] when IsSubscriptions(first) =>
                new(SubscriptionPathKind.Subscription, GetTopic(2), subscription),
            [_, .., var first] when IsSubscriptions(first) => new(SubscriptionPathKind.Subscriptions, GetTopic(1)),
            _ => default,
        };

        return !string.IsNullOrEmpty(result.Topic)
            && (result.Kind == SubscriptionPathKind.Subscriptions || result.Subscription.Length > 0)
            && (result.Kind != SubscriptionPathKind.Rule || result.Rule.Length > 0)
            && !IsNode(result.Topic);

        string GetTopic(int others) => string.Join('/', segments, 0, segments.Length - others);
    }

    private static bool IsSubscriptions(string segment) => segment.Equals(SubscriptionsSegment, StringComparison.OrdinalIgnoreCase);

    private static bool IsRules(string segment) => segment.Equals(RulesSegment, StringComparison.OrdinalIgnoreCase);

    /// <summary>Whether a path names a node such as <c>$Resources</c> or a subqueue, which have no subscriptions.</summary>
    private static bool IsNode(string path) => path is ['$', ..] || path.Contains("/$", StringComparison.Ordinal);
}

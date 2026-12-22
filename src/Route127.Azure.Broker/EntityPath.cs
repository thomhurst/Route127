using System.Diagnostics.CodeAnalysis;

namespace Route127.Azure.Broker;

/// <summary>The parts of the path of an entity. They refer to the text of the path, so parsing does not allocate.</summary>
/// <remarks>
/// Only parses: whether such an entity exists, and whether a name is that of a queue or of a topic, is for the caller to find
/// out. The words of a path are recognised without regard to case, and the parts keep the spelling of the path.
/// </remarks>
internal readonly ref struct EntityPath
{
    private const string Subscriptions = "Subscriptions";
    private const string SubscriptionsInfix = "/" + Subscriptions + "/";
    private const string DeadLetterSuffix = "/$DeadLetterQueue";
    private const string TransferDeadLetterSuffix = "/$Transfer" + DeadLetterSuffix;

    /// <summary>The kind that the path names, or null for a queue or topic, which have paths of the same form.</summary>
    public EntityKind? Kind { get; private init; }

    /// <summary>
    /// The path of the queue, topic or subscription, without a leading <c>/</c>. For a subqueue: the entity it belongs to.
    /// </summary>
    public ReadOnlySpan<char> MainPath { get; private init; }

    /// <summary>The name of the queue or topic. For a subscription: its topic.</summary>
    public ReadOnlySpan<char> Name { get; private init; }

    /// <summary>The name of the subscription, or empty when the path has none.</summary>
    public ReadOnlySpan<char> SubscriptionName { get; private init; }

    /// <summary>Parses a path. Returns false when no entity can have it.</summary>
    /// <param name="path">The path, with or without one leading <c>/</c>.</param>
    /// <param name="result">The parts.</param>
    public static bool TryParse(ReadOnlySpan<char> path, out EntityPath result)
    {
        result = default;
        if (path.StartsWith('/'))
        {
            path = path[1..];
        }

        EntityKind? kind = null;
        if (path.EndsWith(TransferDeadLetterSuffix, StringComparison.OrdinalIgnoreCase))
        {
            kind = EntityKind.TransferDeadLetterQueue;
            path = path[..^TransferDeadLetterSuffix.Length];
        }
        else if (path.EndsWith(DeadLetterSuffix, StringComparison.OrdinalIgnoreCase))
        {
            kind = EntityKind.DeadLetterQueue;
            path = path[..^DeadLetterSuffix.Length];
        }

        var name = path;
        var subscription = ReadOnlySpan<char>.Empty;
        var infix = path.IndexOf(SubscriptionsInfix, StringComparison.OrdinalIgnoreCase);
        if (infix >= 0)
        {
            kind ??= EntityKind.Subscription;
            name = path[..infix];
            subscription = path[(infix + SubscriptionsInfix.Length)..];
            if (subscription.IsEmpty || subscription[0] == '$' || subscription.Contains('/'))
            {
                return false;
            }
        }

        if (name.IsEmpty || name[0] == '$' || HasEmptySegment(name) || HasReservedSegment(name))
        {
            return false;
        }

        result = new EntityPath { Kind = kind, MainPath = path, Name = name, SubscriptionName = subscription };

        return true;
    }

    /// <summary>Whether a name starts or ends with <c>/</c>, or has two in a row.</summary>
    public static bool HasEmptySegment(ReadOnlySpan<char> name) =>
        name.StartsWith('/') || name.EndsWith('/') || name.Contains("//", StringComparison.Ordinal);

    /// <summary>
    /// Whether a segment after the first starts with <c>$</c> or is <c>Subscriptions</c>. In a path these name a subqueue, a
    /// node such as <c>$management</c> or a subscription, so an entity with such a name could not be found.
    /// </summary>
    public static bool HasReservedSegment(ReadOnlySpan<char> name)
    {
        for (var separator = name.IndexOf('/'); separator >= 0; separator = name.IndexOf('/'))
        {
            name = name[(separator + 1)..];
            var end = name.IndexOf('/');
            var segment = end < 0 ? name : name[..end];
            if (segment.StartsWith('$') || segment.Equals(Subscriptions, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Returns the name of the queue or topic in a forwarding setting, which holds a name or an absolute URI. The host of a URI
    /// is ignored. Does not check the name.
    /// </summary>
    /// <param name="value">The setting. Not empty, because that means "none".</param>
    /// <param name="name">The name. Characters after a <c>?</c> or <c>#</c> in a URI stay in it, so that they are refused.</param>
    /// <returns>False when the value looks like a URI but is not a valid one.</returns>
    public static bool TryGetForwardingTarget(string value, [NotNullWhen(true)] out string? name)
    {
        // Without this test, Unix would read a value such as "/queue" as the URI of a file.
        if (!value.Contains("://", StringComparison.Ordinal))
        {
            name = value;

            return true;
        }

        if (!Uri.TryCreate(value, UriKind.Absolute, out var uri))
        {
            name = null;

            return false;
        }

        // Only the first '/' belongs to the URI. Another one is an empty segment, which has to be refused.
        name = Uri.UnescapeDataString(uri.PathAndQuery + uri.Fragment);
        if (name is ['/', ..])
        {
            name = name[1..];
        }

        return true;
    }
}

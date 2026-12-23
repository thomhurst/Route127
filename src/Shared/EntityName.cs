using System.Text;

namespace Route127.Azure;

/// <summary>The rules for the names of entities.</summary>
/// <remarks>
/// This file is compiled into the broker and into the Aspire package, which has no reference to the broker, so that both refuse
/// the same names. Allocates only when there is a problem.
/// </remarks>
internal static class EntityName
{
    private const int MaxQueueOrTopicLength = 260;
    private const int MaxSubscriptionOrRuleLength = 50;
    private const string DefaultRule = "$Default";
    private const string Subscriptions = "Subscriptions";

    /// <summary>Returns why a queue or topic cannot have a name, or null when it can.</summary>
    public static EntityNameProblem? CheckQueueOrTopic(string? name) => Check(name, MaxQueueOrTopicLength, isPath: true);

    /// <summary>Returns why a subscription cannot have a name, or null when it can.</summary>
    public static EntityNameProblem? CheckSubscription(string? name) => Check(name, MaxSubscriptionOrRuleLength, isPath: false);

    /// <summary>Returns why a rule cannot have a name, or null when it can.</summary>
    public static EntityNameProblem? CheckRule(string? name) =>
        string.Equals(name, DefaultRule, StringComparison.OrdinalIgnoreCase)
            ? null
            : Check(name, MaxSubscriptionOrRuleLength, isPath: false);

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

    /// <summary>Checks a name.</summary>
    /// <param name="name">The name.</param>
    /// <param name="maxLength">The largest number of characters.</param>
    /// <param name="isPath">Whether the name can have several segments with <c>/</c> between them.</param>
    private static EntityNameProblem? Check(string? name, int maxLength, bool isPath)
    {
        if (string.IsNullOrEmpty(name))
        {
            return new(EntityNameProblemKind.Empty, "The value supplied must not be empty.");
        }

        if (name.Length > maxLength)
        {
            return new(EntityNameProblemKind.TooLong, $"The value supplied must have at most {maxLength} characters.");
        }

        foreach (var c in name)
        {
            if (c is '@' or '?' or '#' or '*' or '\\' || char.IsControl(c) || (c == '/' && !isPath))
            {
                return new(
                    EntityNameProblemKind.Character,
                    $"'{name}' contains characters that aren't allowed by Service Bus. Entity segments can contain only letters, numbers, periods(.), hyphens(-), and underscores(_). ");
            }
        }

        Rune.DecodeFromUtf16(name, out var first, out _);
        var form = !Rune.IsLetterOrDigit(first) ? "The value supplied must start with a letter or a digit."
            : HasEmptySegment(name) ? "The value supplied must not end with '/' or have two '/' in a row."
            : HasReservedSegment(name) ? "The value supplied must not have 'Subscriptions' or a name that starts with '$' after a '/', because these are reserved."
            : null;

        return form is null ? null : new(EntityNameProblemKind.Form, form);
    }
}

/// <summary>Why a name is not allowed.</summary>
/// <param name="Kind">The rule that the name breaks.</param>
/// <param name="Reason">The rule in words. Only that of <see cref="EntityNameProblemKind.Character"/> repeats the name.</param>
internal readonly record struct EntityNameProblem(EntityNameProblemKind Kind, string Reason);

internal enum EntityNameProblemKind
{
    Empty,
    TooLong,
    Character,
    Form,
}

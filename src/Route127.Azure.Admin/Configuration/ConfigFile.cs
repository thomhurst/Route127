using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>Where the emulator writes its log, from <c>Logging.Type</c>.</summary>
[Flags]
public enum ConfigFileLogging
{
    /// <summary>Nowhere. The file cannot express it.</summary>
    None = 0,

    /// <summary>Standard output.</summary>
    Console = 1,

    /// <summary>A file.</summary>
    File = 2,
}

/// <summary>An error or a warning about a <c>Config.json</c>.</summary>
/// <param name="Path">The JSON path, for example <c>$.UserConfig.Namespaces[0].Queues[2].Properties.LockDuration</c>.</param>
/// <param name="Message">What is wrong and what to write instead. One line.</param>
public sealed record ConfigFileProblem(string Path, string Message)
{
    /// <summary>Returns the path and the message.</summary>
    public override string ToString() => $"{Path}: {Message}";
}

/// <summary>What <see cref="ConfigFileReader"/> found.</summary>
/// <param name="File">
/// The content, or null when the text is not JSON or has no namespace. It is also set when there are errors, so that the
/// caller can check the ranges of the other values and report everything together. Create nothing from it in that case.
/// </param>
/// <param name="Errors">Why the file cannot be used. No two have the same path. Empty for a valid file.</param>
/// <param name="Warnings">What was ignored.</param>
public sealed record ConfigFileResult(
    ConfigFile? File, IReadOnlyList<ConfigFileProblem> Errors, IReadOnlyList<ConfigFileProblem> Warnings);

/// <summary>
/// The content of a <c>Config.json</c>. Creating all topics, then the queues and then the subscriptions, each in the order of
/// its list, creates every forwarding target before the entities that use it.
/// </summary>
/// <remarks>
/// Every description has the origin <see cref="EntityOrigin.Configuration"/> and a value for each property that the file can
/// express. The others are null. When there are errors, a refused value is replaced by its default, a missing name by an
/// empty one, and a rule without a usable filter is left out.
/// </remarks>
/// <param name="NamespaceName">The name of the namespace.</param>
/// <param name="Logging">Where to write the log.</param>
/// <param name="Topics">The topics, in the order of the file.</param>
/// <param name="Queues">The queues, forwarding targets first and otherwise in the order of the file.</param>
/// <param name="Subscriptions">The subscriptions of all topics, in the order of the file.</param>
public sealed record ConfigFile(
    string NamespaceName,
    ConfigFileLogging Logging,
    IReadOnlyList<ConfigFileEntity<TopicDescription>> Topics,
    IReadOnlyList<ConfigFileEntity<QueueDescription>> Queues,
    IReadOnlyList<ConfigFileSubscription> Subscriptions);

/// <summary>A queue, topic or subscription and its place in the file.</summary>
/// <typeparam name="T">The type of the description.</typeparam>
/// <param name="Description">The entity.</param>
/// <param name="Path">The JSON path of the entity.</param>
public record ConfigFileEntity<T>(T Description, string Path)
    where T : EntityDescription
{
    /// <summary>
    /// Returns the JSON path of a value, also when the file does not have it. Property names have the case of the schema,
    /// whatever the case in the file is.
    /// </summary>
    /// <param name="property">The name of the property in the description, for example <c>LockDuration</c>.</param>
    public string GetPath(string property) =>
        property == nameof(EntityDescription.Name) ? $"{Path}.Name" : $"{Path}.Properties.{property}";
}

/// <summary>A subscription, its rules and its place in the file.</summary>
/// <param name="Description">The subscription.</param>
/// <param name="Path">The JSON path of the subscription.</param>
/// <param name="Rules">The rules, in the order of the file. Only <c>$Default</c> when the file has none.</param>
public sealed record ConfigFileSubscription(SubscriptionDescription Description, string Path, IReadOnlyList<ConfigFileRule> Rules)
    : ConfigFileEntity<SubscriptionDescription>(Description, Path);

/// <summary>A rule and its place in the file.</summary>
/// <param name="Description">The rule.</param>
/// <param name="Path">The JSON path of the rule. For a <c>$Default</c> that is not in the file: of its subscription.</param>
public sealed record ConfigFileRule(RuleDescription Description, string Path)
{
    /// <summary>Returns the JSON path of a value.</summary>
    /// <param name="property">The name of the property in the description: <c>Name</c>, <c>Filter</c> or <c>Action</c>.</param>
    public string GetPath(string property) => property switch
    {
        nameof(RuleDescription.Name) => $"{Path}.Name",
        nameof(RuleDescription.Filter) when Description.Filter is SqlFilter => $"{Path}.Properties.SqlFilter.SqlExpression",
        nameof(RuleDescription.Filter) => $"{Path}.Properties.CorrelationFilter",
        nameof(RuleDescription.Action) => $"{Path}.Properties.Action.SqlExpression",
        _ => $"{Path}.Properties.{property}",
    };
}

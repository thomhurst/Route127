using System.Globalization;
using System.Xml;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>Checks the values that <see cref="ConfigFileReader"/> read, with the same rules as the management API.</summary>
/// <remarks>A pure function, so any thread can call it.</remarks>
public static class ConfigFileValidator
{
    /// <summary>
    /// Returns every reason why the file cannot be used: the errors of the reader, and then those of the values that the broker
    /// would refuse. No two have the same path. Empty for a valid file.
    /// </summary>
    /// <param name="result">The result of the reader.</param>
    /// <param name="ruleCompiler">Finds invalid SQL expressions.</param>
    /// <param name="tier">The tier of the namespace.</param>
    public static IReadOnlyList<ConfigFileProblem> GetErrors(
        ConfigFileResult result, IRuleCompiler ruleCompiler, NamespaceTier tier = NamespaceTier.Standard)
    {
        ArgumentNullException.ThrowIfNull(result);
        ArgumentNullException.ThrowIfNull(ruleCompiler);

        if (result.File is not { } file)
        {
            return result.Errors;
        }

        var problems = new ConfigProblems();
        foreach (var error in result.Errors)
        {
            problems.AddError(error.Path, error.Message);
        }

        foreach (var topic in file.Topics)
        {
            AddErrors(problems, topic, EntityValidation.Validate(topic.Description, tier));
        }

        foreach (var queue in file.Queues)
        {
            AddErrors(problems, queue, EntityValidation.Validate(queue.Description, tier));
        }

        foreach (var subscription in file.Subscriptions)
        {
            AddErrors(problems, subscription, EntityValidation.Validate(subscription.Description));
            foreach (var rule in subscription.Rules)
            {
                CheckRule(problems, rule, ruleCompiler);
            }
        }

        return problems.Errors;
    }

    private static void AddErrors<T>(ConfigProblems problems, ConfigFileEntity<T> entity, IReadOnlyList<EntityPropertyError> errors)
        where T : EntityDescription
    {
        foreach (var error in errors)
        {
            var value = error.Property switch
            {
                nameof(EntityDescription.Name) => entity.Description.Name,
                nameof(ReceivableDescription.ForwardTo) => (entity.Description as ReceivableDescription)?.ForwardTo,
                nameof(ReceivableDescription.ForwardDeadLetteredMessagesTo) =>
                    (entity.Description as ReceivableDescription)?.ForwardDeadLetteredMessagesTo,
                _ => null,
            };
            problems.AddError(
                entity.GetPath(error.Property),
                error.Range is { } range ? DescribeRange(range) : Describe(value, error.Error));
        }
    }

    private static void CheckRule(ConfigProblems problems, ConfigFileRule rule, IRuleCompiler ruleCompiler)
    {
        var description = rule.Description;
        var errors = EntityValidation.Validate(description);
        foreach (var error in errors)
        {
            Add(error.Property, error.Error);
        }

        // The compiler stops at the first error and does not say which part it is in, so compile each part alone. A part that
        // already has an error, such as an expression that is too long, is not compiled.
        if (!HasError(nameof(description.Filter)))
        {
            Compile(nameof(description.Filter), description with { Action = null });
        }

        if (description.Action is not null && !HasError(nameof(description.Action)))
        {
            Compile(nameof(description.Action), description with { Filter = new TrueFilter() });
        }

        bool HasError(string property) => errors.Any(error => error.Property == property);

        void Compile(string property, RuleDescription part)
        {
            if (ruleCompiler.Compile(part) is { IsSuccess: false } refused)
            {
                Add(property, refused.Error);
            }
        }

        void Add(string property, BrokerError error)
        {
            var value = property switch
            {
                nameof(description.Name) => description.Name,
                nameof(description.Filter) => (description.Filter as SqlFilter)?.Expression,
                nameof(description.Action) => description.Action?.SqlExpression,
                _ => null,
            };
            problems.AddError(rule.GetPath(property), Describe(value, error));
        }
    }

    private static string DescribeRange(EntityValueRange range)
    {
        var type = range.Value is TimeSpan ? "duration" : "whole number";

        return $"{Format(range.Value)} is not allowed. Use a {type} from {Format(range.Minimum, quote: false)} to {Format(range.Maximum, quote: false)}.";
    }

    private static string Describe(string? value, BrokerError error)
    {
        var reason = ConfigText.Explain(error);

        return value is null ? reason : $"{ConfigText.Quote(value)} is not allowed. {reason}";
    }

    /// <summary>Returns a value as it would be in the file.</summary>
    private static string Format(object value, bool quote = true) => value is TimeSpan duration
        ? quote ? $"\"{XmlConvert.ToString(duration)}\"" : XmlConvert.ToString(duration)
        : Convert.ToString(value, CultureInfo.InvariantCulture)!;
}

using Route127.Azure.Broker;
using Route127.Testing;

namespace Route127.Azure.Filters.Tests;

/// <summary>Short ways to compile and evaluate rules.</summary>
internal static class Rules
{
    public static BrokerResult<IRuleEvaluator> TryCompile(string expression, params (string Name, object? Value)[] parameters) =>
        new RuleCompiler().Compile(new RuleDescription("rule", new SqlFilter(expression, ToProperties(parameters))));

    public static IRuleEvaluator Compile(string expression, params (string Name, object? Value)[] parameters) =>
        Compile(new SqlFilter(expression, ToProperties(parameters)));

    public static IRuleEvaluator Compile(RuleFilter filter, RuleAction? action = null)
    {
        var result = new RuleCompiler().Compile(new RuleDescription("rule", filter, action));

        return result.IsSuccess ? result.Value : throw new InvalidOperationException(result.Error.Detail);
    }

    public static BrokerResult<IRuleEvaluator> TryCompileAction(string action, params (string Name, object? Value)[] parameters) =>
        new RuleCompiler().Compile(new RuleDescription("rule", new TrueFilter(), new RuleAction(action, ToProperties(parameters))));

    /// <summary>Evaluates a rule with an action, and returns the message with the changes.</summary>
    public static IMessagePropertyReader Apply(IRuleEvaluator rule, FakeMessagePropertyReader message)
    {
        var result = rule.Evaluate(message);
        if (result.Outcome != RuleOutcome.Match)
        {
            throw new InvalidOperationException($"{result.Outcome}: {result.Error}");
        }

        var factory = new FakeMessagePropertyReaderFactory();
        var original = factory.SetProperties(new EncodedMessage(default, default), message);

        return factory.Create(new FakeMessageRewriter(factory).Apply(original, result.Changes!).Value!);
    }

    public static FakeMessagePropertyReader Message(params (string Name, object? Value)[] user) => new(ToProperties(user));

    public static FakeMessagePropertyReader SystemMessage(params (string Name, object? Value)[] system) => new(system: ToProperties(system));

    /// <summary>Returns "true", "false", "unknown" or "error". A filter that does not match is false if its opposite matches.</summary>
    public static string GetTruth(string condition, IMessagePropertyReader? message = null, params (string Name, object? Value)[] parameters)
    {
        message ??= Message();
        var outcome = Compile(condition, parameters).Evaluate(message).Outcome;
        var opposite = Compile($"NOT ({condition})", parameters).Evaluate(message).Outcome;

        return (outcome, opposite) switch
        {
            (RuleOutcome.Match, RuleOutcome.NoMatch) => "true",
            (RuleOutcome.NoMatch, RuleOutcome.Match) => "false",
            (RuleOutcome.NoMatch, RuleOutcome.NoMatch) => "unknown",
            (RuleOutcome.Error, RuleOutcome.Error) => "error",
            _ => $"{outcome}, but the opposite is {opposite}",
        };
    }

    public static Dictionary<string, PropertyValue> ToProperties((string Name, object? Value)[] values) =>
        values.ToDictionary(item => item.Name, item => ToValue(item.Value));

    public static PropertyValue ToValue(object? value) => value switch
    {
        null => default,
        PropertyValue property => property,
        string text => PropertyValue.FromString(text),
        bool boolean => PropertyValue.FromBoolean(boolean),
        int integer => PropertyValue.FromInt32(integer),
        long integer => PropertyValue.FromInt64(integer),
        double number => PropertyValue.FromDouble(number),
        DateTimeOffset time => PropertyValue.FromDateTime(time),
        TimeSpan duration => PropertyValue.FromTimeSpan(duration),
        Guid guid => PropertyValue.FromGuid(guid),
        Uri uri => PropertyValue.FromUri(uri),
        byte[] bytes => PropertyValue.FromBinary(bytes),
        _ => throw new ArgumentException($"No property value for {value.GetType()}."),
    };
}

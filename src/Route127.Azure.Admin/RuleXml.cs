using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>Reads and writes the description of a rule.</summary>
/// <remarks>
/// A condition that would be lost is refused, because a rule without one of its conditions matches too much. Expressions are not
/// checked. <see cref="IRuleCompiler"/> does that.
/// </remarks>
internal static class RuleXml
{
    public const string Name = "RuleDescription";

    private const string DefaultRuleName = "$Default";
    private const int CompatibilityLevel = 20;

    /// <summary>Reads the current element. Returns null after an error, which the reader keeps.</summary>
    /// <param name="reader">The reader.</param>
    /// <param name="name">The name in the path of the request, or null to use the name in the element.</param>
    public static RuleDescription? Read(DescriptionReader reader, string? name)
    {
        string? ownName = null;
        RuleFilter? filter = null;
        RuleAction? action = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var inside = reader.Enter(); inside && NextChild(reader, seen);)
        {
            switch (reader.Name)
            {
                case "Filter":
                    filter = ReadFilter(reader);
                    break;
                case "Action":
                    action = ReadAction(reader);
                    break;
                case "Name":
                    ownName = reader.ReadString();
                    break;
                default:
                    reader.Skip();
                    break;
            }
        }

        if (filter is null)
        {
            // Does nothing when the filter could not be read.
            reader.FailRequest("The rule has no Filter.");
        }

        return reader.Error.IsSuccess ? new RuleDescription(name ?? ownName ?? DefaultRuleName, filter!, action) : null;
    }

    /// <summary>Writes the element with the rule.</summary>
    public static void Write(AtomWriter writer, RuleDescription rule, EntryForm form, bool isInFeed)
    {
        writer.StartDescription(Name);
        WriteFilter(writer, rule.Filter, form, isInFeed);
        if (rule.Action is { } action)
        {
            writer.Start("Action", "SqlRuleAction");
            WriteStatement(writer, action.SqlExpression, action.Parameters, form, isInFeed);
        }
        else
        {
            writer.Start("Action", "EmptyRuleAction");
        }

        writer.EndShort();
        writer.WriteExact("CreatedAt", rule.CreatedAt);
        writer.Write("Name", rule.Name);
        writer.End();
    }

    private static RuleFilter? ReadFilter(DescriptionReader reader)
    {
        switch (ReadTypeName(reader))
        {
            // The type says everything, so the expression in these two is ignored.
            case "TrueFilter":
                reader.Skip();
                return new TrueFilter();
            case "FalseFilter":
                reader.Skip();
                return new FalseFilter();
            case "SqlFilter":
                return ReadStatement(reader) is var (expression, parameters) ? new SqlFilter(expression, parameters) : null;
            case "CorrelationFilter":
                return ReadCorrelationFilter(reader);
            default:
                FailType(reader);
                return null;
        }
    }

    private static RuleAction? ReadAction(DescriptionReader reader)
    {
        if (reader.SkipNil())
        {
            return null;
        }

        switch (ReadTypeName(reader))
        {
            case "EmptyRuleAction":
                reader.Skip();
                return null;
            case "SqlRuleAction":
                return ReadStatement(reader) is var (expression, parameters) ? new RuleAction(expression, parameters) : null;
            default:
                FailType(reader);
                return null;
        }
    }

    /// <summary>Returns the type of the current element, or null when it has none in the namespace of descriptions.</summary>
    private static string? ReadTypeName(DescriptionReader reader) =>
        reader.GetTypeName() is { Namespace: XmlNamespaces.Description } type ? type.Name : null;

    private static void FailType(DescriptionReader reader) => reader.FailRequest(
        reader.GetTypeName() is { } type
            ? $"The type {RuleValuesXml.Quote(type.Text)} of the {reader.Name} is not supported."
            : $"The {reader.Name} has no type.");

    private static (string Expression, IReadOnlyDictionary<string, PropertyValue>? Parameters)? ReadStatement(DescriptionReader reader)
    {
        var name = reader.Name;
        string? expression = null;
        IReadOnlyDictionary<string, PropertyValue>? parameters = null;
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var inside = reader.Enter(); inside && NextChild(reader, seen);)
        {
            switch (reader.Name)
            {
                case "SqlExpression":
                    expression = reader.ReadString();
                    break;
                case "Parameters":
                    parameters = RuleValuesXml.Read(reader);
                    break;
                default:
                    reader.Skip();
                    break;
            }
        }

        if (expression is null)
        {
            reader.FailRequest($"The {name} has no SqlExpression.");
        }

        return reader.Error.IsSuccess ? (expression!, parameters) : null;
    }

    private static CorrelationFilter ReadCorrelationFilter(DescriptionReader reader)
    {
        var filter = new CorrelationFilter();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var inside = reader.Enter(); inside && NextChild(reader, seen);)
        {
            switch (reader.Name)
            {
                case "CorrelationId":
                    filter = filter with { CorrelationId = reader.ReadString() };
                    break;
                case "MessageId":
                    filter = filter with { MessageId = reader.ReadString() };
                    break;
                case "To":
                    filter = filter with { To = reader.ReadString() };
                    break;
                case "ReplyTo":
                    filter = filter with { ReplyTo = reader.ReadString() };
                    break;
                case "Label":
                    filter = filter with { Label = reader.ReadString() };
                    break;
                case "SessionId":
                    filter = filter with { SessionId = reader.ReadString() };
                    break;
                case "ReplyToSessionId":
                    filter = filter with { ReplyToSessionId = reader.ReadString() };
                    break;
                case "ContentType":
                    filter = filter with { ContentType = reader.ReadString() };
                    break;
                case "Properties":
                    filter = filter with { Properties = RuleValuesXml.Read(reader) };
                    break;

                // These two are not conditions.
                case "CompatibilityLevel" or "RequiresPreprocessing":
                    reader.Skip();
                    break;
                default:
                    reader.FailRequest($"The element {RuleValuesXml.Quote(reader.Name)} is not supported in a CorrelationFilter.");
                    break;
            }
        }

        return filter;
    }

    /// <summary>Moves to the next child. Fails when there was one with the same name, because one of the two would be lost.</summary>
    private static bool NextChild(DescriptionReader reader, HashSet<string> seen)
    {
        if (!reader.NextChild())
        {
            return false;
        }

        if (seen.Add(reader.Name))
        {
            return true;
        }

        reader.FailRequest($"The element {RuleValuesXml.Quote(reader.Name)} occurs more than once.");

        return false;
    }

    private static void WriteFilter(AtomWriter writer, RuleFilter filter, EntryForm form, bool isInFeed)
    {
        switch (filter)
        {
            case TrueFilter:
                writer.Start("Filter", "TrueFilter");
                WriteExpression(writer, "1=1");
                break;
            case FalseFilter:
                writer.Start("Filter", "FalseFilter");
                WriteExpression(writer, "1=0");
                break;
            case SqlFilter sql:
                writer.Start("Filter", "SqlFilter");
                WriteStatement(writer, sql.Expression, sql.Parameters, form, isInFeed);
                break;
            case CorrelationFilter correlation:
                writer.Start("Filter", "CorrelationFilter");
                WriteOptional(writer, "CorrelationId", correlation.CorrelationId);
                WriteOptional(writer, "MessageId", correlation.MessageId);
                WriteOptional(writer, "To", correlation.To);
                WriteOptional(writer, "ReplyTo", correlation.ReplyTo);
                WriteOptional(writer, "Label", correlation.Label);
                WriteOptional(writer, "SessionId", correlation.SessionId);
                WriteOptional(writer, "ReplyToSessionId", correlation.ReplyToSessionId);
                WriteOptional(writer, "ContentType", correlation.ContentType);
                if (correlation.Properties is { } properties)
                {
                    RuleValuesXml.Write(writer, "Properties", properties, isInFeed);
                }

                break;
            default:
                throw new ArgumentException("The type of the filter is unknown.", nameof(filter));
        }

        writer.EndShort();
    }

    private static void WriteStatement(
        AtomWriter writer, string expression, IReadOnlyDictionary<string, PropertyValue>? parameters, EntryForm form, bool isInFeed)
    {
        WriteExpression(writer, expression);

        // The responses to a create and an update leave the element out when the request did.
        if (parameters is not null || form == EntryForm.Get)
        {
            RuleValuesXml.Write(writer, "Parameters", parameters, isInFeed);
        }
    }

    private static void WriteExpression(AtomWriter writer, string expression)
    {
        writer.Write("SqlExpression", expression);
        writer.Write("CompatibilityLevel", CompatibilityLevel);
    }

    private static void WriteOptional(AtomWriter writer, string name, string? value)
    {
        if (value is not null)
        {
            writer.Write(name, value);
        }
    }
}

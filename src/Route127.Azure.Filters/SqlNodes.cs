using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>The result of a condition.</summary>
internal enum SqlTruth : byte
{
    False,
    True,
    Unknown,

    /// <summary>Evaluation failed. <see cref="SqlContext.Error"/> has the reason.</summary>
    Error,
}

/// <summary>The state of one evaluation. The nodes themselves never change.</summary>
internal struct SqlContext(IMessagePropertyReader message)
{
    /// <summary>The message.</summary>
    public readonly IMessagePropertyReader Message = message;

    /// <summary>The reason of the first failure, or null. Never contains a value of the message.</summary>
    public string? Error { get; private set; }

    /// <summary>Whether evaluation failed. The value that a node returned is then meaningless.</summary>
    public readonly bool HasFailed => Error is not null;

    /// <summary>Records a failure.</summary>
    public PropertyValue Fail(string reason)
    {
        Error ??= reason;

        return default;
    }
}

/// <summary>A part of an expression. Immutable.</summary>
internal abstract class SqlNode;

/// <summary>A part of an expression that has a value. An unknown value has the kind <see cref="PropertyValueKind.Null"/>.</summary>
internal abstract class ValueNode : SqlNode
{
    /// <summary>Returns the value. The caller checks <see cref="SqlContext.HasFailed"/> afterwards.</summary>
    public abstract PropertyValue Evaluate(ref SqlContext context);
}

/// <summary>A part of an expression that is true, false or unknown.</summary>
internal abstract class ConditionNode : SqlNode
{
    /// <summary>Returns the result.</summary>
    public abstract SqlTruth Evaluate(ref SqlContext context);

    /// <summary>Applies NOT. Unknown stays unknown.</summary>
    protected static SqlTruth Negate(SqlTruth truth) => truth switch
    {
        SqlTruth.True => SqlTruth.False,
        SqlTruth.False => SqlTruth.True,
        _ => truth,
    };

    /// <summary>Converts to a result, with NOT applied when <paramref name="isNegated"/> is set.</summary>
    protected static SqlTruth ToTruth(bool value, bool isNegated = false) => value != isNegated ? SqlTruth.True : SqlTruth.False;
}

/// <summary>A constant or the value of a parameter.</summary>
internal sealed class ConstantNode(PropertyValue value) : ValueNode
{
    public PropertyValue Value { get; } = value;

    public override PropertyValue Evaluate(ref SqlContext context) => Value;
}

/// <summary>A property that the expression names.</summary>
internal sealed class PropertyNode : ValueNode
{
    public PropertyNode(string name, bool isSystem)
    {
        Name = name;
        IsSystem = isSystem;
        if (!isSystem)
        {
            return;
        }

        if (SystemProperties.TryGetName(name, out var known))
        {
            Name = known;
        }
        else
        {
            Error = $"The system property 'sys.{name}' does not exist.";
        }
    }

    /// <summary>The name without its scope. A system property that exists has its usual spelling.</summary>
    public string Name { get; }

    /// <summary>Whether the name has the scope <c>sys</c>.</summary>
    public bool IsSystem { get; }

    /// <summary>Why the property cannot be used, or null. Only for a system property that does not exist.</summary>
    public string? Error { get; }

    public override PropertyValue Evaluate(ref SqlContext context)
    {
        TryRead(ref context, out var value);

        return value;
    }

    /// <summary>Returns whether the property is present. The caller checks <see cref="SqlContext.HasFailed"/> afterwards.</summary>
    public bool TryRead(ref SqlContext context, out PropertyValue value)
    {
        if (Error is not null)
        {
            value = context.Fail(Error);

            return false;
        }

        // The reader decides what it writes when there is no value, so do not use that.
        var isPresent = IsSystem ? context.Message.TryGetSystem(Name, out value) : context.Message.TryGetUser(Name, out value);
        if (!isPresent)
        {
            value = default;
        }

        return isPresent;
    }
}

/// <summary><c>property(expression)</c>: a property whose name is the value of an expression.</summary>
internal sealed class PropertyFunctionNode(ValueNode name) : ValueNode
{
    private const string SystemPrefix = "sys.";

    public override PropertyValue Evaluate(ref SqlContext context)
    {
        var argument = name.Evaluate(ref context);
        if (context.HasFailed || SqlOperators.IsUnknown(argument))
        {
            return default;
        }

        if (argument.Kind != PropertyValueKind.String)
        {
            return context.Fail("The argument of the function 'property' is not a string.");
        }

        var text = (string)argument.Reference!;
        PropertyValue value;
        if (!text.StartsWith(SystemPrefix, StringComparison.OrdinalIgnoreCase))
        {
            return context.Message.TryGetUser(text, out value) ? value : default;
        }

        // The name can come from the message, so the error does not repeat it.
        return !SystemProperties.TryGetName(text.AsSpan(SystemPrefix.Length), out var systemName)
            ? context.Fail("The argument of the function 'property' names a system property that does not exist.")
            : context.Message.TryGetSystem(systemName, out value) ? value : default;
    }
}

/// <summary><c>newid()</c>: a new GUID for each evaluation.</summary>
internal sealed class NewIdNode : ValueNode
{
    public override PropertyValue Evaluate(ref SqlContext context) => PropertyValue.FromGuid(Guid.NewGuid());
}

/// <summary>A sign before a value.</summary>
internal sealed class SignNode(ValueNode operand, bool isMinus) : ValueNode
{
    public override PropertyValue Evaluate(ref SqlContext context)
    {
        var value = operand.Evaluate(ref context);

        return context.HasFailed ? default : SqlOperators.ApplySign(value, isMinus, ref context);
    }
}

/// <summary>An operator and its right operand.</summary>
internal readonly record struct ArithmeticStep(SqlTokenKind Operator, ValueNode Operand);

/// <summary>Values joined by operators that bind equally, evaluated from left to right.</summary>
internal sealed class ArithmeticNode(ValueNode first, ArithmeticStep[] steps) : ValueNode
{
    public override PropertyValue Evaluate(ref SqlContext context)
    {
        var result = first.Evaluate(ref context);
        foreach (var step in steps)
        {
            if (context.HasFailed)
            {
                return default;
            }

            var operand = step.Operand.Evaluate(ref context);
            if (context.HasFailed)
            {
                return default;
            }

            result = SqlOperators.Calculate(step.Operator, result, operand, ref context);
        }

        return result;
    }
}

/// <summary>Conditions joined by AND, or by OR. Stops as soon as the result is certain.</summary>
internal sealed class LogicalNode(ConditionNode[] operands, bool isOr) : ConditionNode
{
    public override SqlTruth Evaluate(ref SqlContext context)
    {
        var decisive = isOr ? SqlTruth.True : SqlTruth.False;
        var result = isOr ? SqlTruth.False : SqlTruth.True;
        foreach (var operand in operands)
        {
            var truth = operand.Evaluate(ref context);
            if (truth == decisive || truth == SqlTruth.Error)
            {
                return truth;
            }

            if (truth == SqlTruth.Unknown)
            {
                result = SqlTruth.Unknown;
            }
        }

        return result;
    }
}

/// <summary><c>NOT condition</c>.</summary>
internal sealed class NotNode(ConditionNode operand) : ConditionNode
{
    public override SqlTruth Evaluate(ref SqlContext context) => Negate(operand.Evaluate(ref context));
}

/// <summary>Two values with a comparison operator between them.</summary>
internal sealed class ComparisonNode(SqlTokenKind comparison, ValueNode left, ValueNode right) : ConditionNode
{
    public override SqlTruth Evaluate(ref SqlContext context)
    {
        var leftValue = left.Evaluate(ref context);
        if (context.HasFailed)
        {
            return SqlTruth.Error;
        }

        var rightValue = right.Evaluate(ref context);

        return context.HasFailed ? SqlTruth.Error : SqlOperators.Compare(comparison, leftValue, rightValue);
    }
}

/// <summary><c>property IS [NOT] NULL</c>. Never unknown.</summary>
internal sealed class IsNullNode(PropertyNode property, bool isNegated) : ConditionNode
{
    public override SqlTruth Evaluate(ref SqlContext context)
    {
        var value = property.Evaluate(ref context);

        return context.HasFailed ? SqlTruth.Error : ToTruth(value.Kind == PropertyValueKind.Null, isNegated);
    }
}

/// <summary><c>EXISTS(property)</c>. True also for a property with a null value.</summary>
internal sealed class ExistsNode(PropertyNode property) : ConditionNode
{
    public override SqlTruth Evaluate(ref SqlContext context)
    {
        var isPresent = property.TryRead(ref context, out _);

        return context.HasFailed ? SqlTruth.Error : ToTruth(isPresent);
    }
}

/// <summary><c>value [NOT] IN (items)</c>. The same as comparing the value with each item and joining the results with OR.</summary>
internal sealed class InNode(ValueNode value, ValueNode[] items, bool isNegated) : ConditionNode
{
    public override SqlTruth Evaluate(ref SqlContext context)
    {
        var left = value.Evaluate(ref context);
        if (context.HasFailed)
        {
            return SqlTruth.Error;
        }

        if (SqlOperators.IsUnknown(left))
        {
            return SqlTruth.Unknown;
        }

        var result = SqlTruth.False;
        foreach (var item in items)
        {
            var right = item.Evaluate(ref context);
            if (context.HasFailed)
            {
                return SqlTruth.Error;
            }

            var truth = SqlOperators.Compare(SqlTokenKind.Equal, left, right);
            if (truth == SqlTruth.True)
            {
                result = truth;
                break;
            }

            if (truth == SqlTruth.Unknown)
            {
                result = truth;
            }
        }

        return isNegated ? Negate(result) : result;
    }
}

/// <summary><c>value [NOT] LIKE pattern [ESCAPE escape]</c>.</summary>
internal sealed class LikeNode : ConditionNode
{
    private readonly ValueNode _value;
    private readonly ValueNode _pattern;
    private readonly ValueNode? _escape;
    private readonly bool _isNegated;

    /// <summary>The pattern, when it does not depend on the message.</summary>
    private readonly LikePattern? _compiled;

    private LikeNode(ValueNode value, ValueNode pattern, ValueNode? escape, bool isNegated, LikePattern? compiled)
    {
        _value = value;
        _pattern = pattern;
        _escape = escape;
        _isNegated = isNegated;
        _compiled = compiled;
    }

    /// <summary>Creates the node, or returns null when a constant pattern or escape string is invalid.</summary>
    public static LikeNode? Create(ValueNode value, ValueNode pattern, ValueNode? escape, bool isNegated, out LikePatternError error)
    {
        error = LikePatternError.None;
        char? escapeCharacter = null;
        if (escape is ConstantNode constantEscape && !SqlOperators.IsUnknown(constantEscape.Value)
            && !TryGetEscape(constantEscape.Value, out escapeCharacter))
        {
            error = LikePatternError.Escape;

            return null;
        }

        LikePattern? compiled = null;
        if ((escape is null || escapeCharacter is not null) && pattern is ConstantNode { Value: { Kind: PropertyValueKind.String, Reference: string text } })
        {
            compiled = LikePattern.Create(text, escapeCharacter, out error);
            if (compiled is null)
            {
                return null;
            }
        }

        return new LikeNode(value, pattern, escape, isNegated, compiled);
    }

    public override SqlTruth Evaluate(ref SqlContext context)
    {
        var value = _value.Evaluate(ref context);
        if (context.HasFailed)
        {
            return SqlTruth.Error;
        }

        if (_compiled is not null)
        {
            return Match(value, _compiled);
        }

        var pattern = _pattern.Evaluate(ref context);
        if (context.HasFailed)
        {
            return SqlTruth.Error;
        }

        var escape = _escape is null ? default : _escape.Evaluate(ref context);
        if (context.HasFailed)
        {
            return SqlTruth.Error;
        }

        if (SqlOperators.IsUnknown(value) || SqlOperators.IsUnknown(pattern) || (_escape is not null && SqlOperators.IsUnknown(escape)))
        {
            return SqlTruth.Unknown;
        }

        char? escapeCharacter = null;
        if (_escape is not null && !TryGetEscape(escape, out escapeCharacter))
        {
            return Fail(LikePatternError.Escape, ref context);
        }

        if (pattern.Kind != PropertyValueKind.String)
        {
            return SqlOperators.CompareDifferentTypes();
        }

        // An invalid pattern is an error whatever the type of the value is.
        var patternText = (string)pattern.Reference!;
        LikePatternError error;
        if (value.Kind != PropertyValueKind.String)
        {
            error = LikePattern.Validate(patternText, escapeCharacter);

            return error == LikePatternError.None ? SqlOperators.CompareDifferentTypes() : Fail(error, ref context);
        }

        var isMatch = LikePattern.IsMatch(patternText, escapeCharacter, (string)value.Reference!, out error);

        return error == LikePatternError.None ? ToTruth(isMatch, _isNegated) : Fail(error, ref context);
    }

    private static SqlTruth Fail(LikePatternError error, ref SqlContext context)
    {
        context.Fail($"LIKE could not be evaluated: {LikePattern.Describe(error)}.");

        return SqlTruth.Error;
    }

    private static bool TryGetEscape(PropertyValue value, out char? escape)
    {
        escape = value is { Kind: PropertyValueKind.String, Reference: string { Length: 1 } text } ? text[0] : null;

        return escape is not null;
    }

    private SqlTruth Match(PropertyValue value, LikePattern pattern) =>
        SqlOperators.IsUnknown(value) ? SqlTruth.Unknown
        : value.Kind != PropertyValueKind.String ? SqlOperators.CompareDifferentTypes()
        : ToTruth(pattern.IsMatch((string)value.Reference!), _isNegated);
}

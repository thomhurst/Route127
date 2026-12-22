using System.Globalization;
using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>
/// Builds the tree of an expression. Conditions and values share one parsing method, and the kind of a node is checked where the
/// node is used. So a parenthesis never needs a second attempt.
/// </summary>
internal sealed class SqlParser
{
    /// <summary>The most characters in an expression.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas</remarks>
    public const int MaxLength = 1024;

    /// <summary>The most levels of parentheses, <c>NOT</c>, signs and function calls. Our own limit, to protect the stack.</summary>
    public const int MaxDepth = 64;

    /// <summary>The most statements in an action. Microsoft calls them "expressions per rule action".</summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas</remarks>
    public const int MaxStatements = 32;

    private const int MaxQuotedLength = 40;

    private readonly string _text;
    private readonly List<SqlToken> _tokens;
    private readonly IReadOnlyDictionary<string, PropertyValue>? _parameters;
    private int _index;
    private int _depth;
    private SqlSyntaxError _error;

    private SqlParser(string text, List<SqlToken> tokens, IReadOnlyDictionary<string, PropertyValue>? parameters)
    {
        _text = text;
        _tokens = tokens;
        _parameters = parameters;
    }

    private enum Binding : byte
    {
        None,
        Or,
        And,
        Not,
        Comparison,
        Additive,
        Multiplicative,
        Sign,
    }

    private SqlToken Current => _tokens[_index];

    /// <summary>Parses the expression of a filter. Returns null and the error when it is invalid.</summary>
    public static ConditionNode? ParseFilter(string text, IReadOnlyDictionary<string, PropertyValue>? parameters, out SqlSyntaxError error)
    {
        if (Create(text, parameters, out error) is not { } parser)
        {
            return null;
        }

        var condition = parser.ParseCondition(Binding.Or);
        if (condition is not null && parser.Current.Kind != SqlTokenKind.End)
        {
            condition = parser.FailExpected<ConditionNode>("an operator or the end of the expression");
        }

        error = parser._error;

        return condition;
    }

    /// <summary>Parses the statements of an action. Returns null and the error when one is invalid.</summary>
    public static ActionStatement[]? ParseAction(string text, IReadOnlyDictionary<string, PropertyValue>? parameters, out SqlSyntaxError error)
    {
        if (Create(text, parameters, out error) is not { } parser)
        {
            return null;
        }

        var statements = parser.ParseStatements();
        error = parser._error;

        return statements;
    }

    /// <summary>Checks the length and finds the tokens, which filters and actions do in the same way.</summary>
    private static SqlParser? Create(string text, IReadOnlyDictionary<string, PropertyValue>? parameters, out SqlSyntaxError error)
    {
        if (text.Length > MaxLength)
        {
            error = new SqlSyntaxError(MaxLength, "the expression is longer than 1,024 characters");

            return null;
        }

        return SqlLexer.Tokenize(text, out error) is { } tokens ? new SqlParser(text, tokens, parameters) : null;
    }

    /// <summary>
    /// How tightly an operator between two operands binds. This is the only place that decides it. The usual SQL order,
    /// because Microsoft's documentation gives none.
    /// </summary>
    private static Binding GetBinding(SqlTokenKind kind) => kind switch
    {
        SqlTokenKind.Or => Binding.Or,
        SqlTokenKind.And => Binding.And,
        SqlTokenKind.Equal or SqlTokenKind.NotEqual or SqlTokenKind.Greater or SqlTokenKind.GreaterOrEqual
            or SqlTokenKind.Less or SqlTokenKind.LessOrEqual or SqlTokenKind.Is or SqlTokenKind.In or SqlTokenKind.Like
            or SqlTokenKind.Not => Binding.Comparison, // NOT between operands is the start of NOT IN or NOT LIKE.
        SqlTokenKind.Plus or SqlTokenKind.Minus => Binding.Additive,
        SqlTokenKind.Star or SqlTokenKind.Slash or SqlTokenKind.Percent => Binding.Multiplicative,
        _ => Binding.None,
    };

    /// <summary>Parses statements up to the end. Each may end with a semicolon, and a comma may stand between two of them.</summary>
    private ActionStatement[]? ParseStatements()
    {
        List<ActionStatement> statements = [];
        do
        {
            if (statements.Count == MaxStatements)
            {
                return Fail<ActionStatement[]>(Current.Position, "the action has more than 32 statements");
            }

            if (ParseStatement() is not { } statement)
            {
                return null;
            }

            statements.Add(statement);
            TrySkip(SqlTokenKind.Semicolon);
        }
        while (TrySkip(SqlTokenKind.Comma) || Current.Kind != SqlTokenKind.End);

        return [.. statements];
    }

    private ActionStatement? ParseStatement()
    {
        var isRemoval = Current.Kind == SqlTokenKind.Remove;
        if (!isRemoval && Current.Kind != SqlTokenKind.Set)
        {
            return FailExpected<ActionStatement>("SET or REMOVE");
        }

        _index++;
        var position = Current.Position;
        if (ParseProperty() is not { } property)
        {
            return null;
        }

        if (isRemoval)
        {
            return property.IsSystem
                ? Fail<ActionStatement>(position, "expected an application property, because a system property cannot be removed")
                : new RemoveStatement(property.Name);
        }

        // A name that does not exist fails at evaluation, as it does in an expression.
        if (property is { IsSystem: true, Error: null } && !SystemProperties.IsSettable(property.Name))
        {
            return Fail<ActionStatement>(position, "expected a system property that an action can set");
        }

        return Expect(SqlTokenKind.Equal, "'='") && ParseValue(Binding.Or) is { } value
            ? property.IsSystem ? new SetSystemStatement(property, value) : new SetUserStatement(property.Name, value)
            : null;
    }

    /// <summary>Parses a condition or a value, up to the first operator that binds less tightly than <paramref name="minimum"/>.</summary>
    private SqlNode? Parse(Binding minimum)
    {
        var start = _index;
        var left = ParseOperand();
        while (left is not null)
        {
            var binding = GetBinding(Current.Kind);
            if (binding == Binding.None || binding < minimum)
            {
                return left;
            }

            left = binding switch
            {
                Binding.Or or Binding.And => ParseLogical(left, start, binding),
                Binding.Comparison => ParseComparison(left, start),
                _ => ParseArithmetic(left, start, binding),
            };
        }

        return null;
    }

    private ConditionNode? ParseCondition(Binding minimum)
    {
        var start = _index;
        var node = Parse(minimum);
        if (node is ValueNode && Current.Kind is not (SqlTokenKind.End or SqlTokenKind.RightParenthesis or SqlTokenKind.And or SqlTokenKind.Or))
        {
            // Most likely an operator is missing here, so name this position instead of the start.
            return FailExpected<ConditionNode>("an operator");
        }

        return node is null ? null : RequireCondition(node, start);
    }

    private ValueNode? ParseValue(Binding minimum)
    {
        var start = _index;

        return Parse(minimum) is { } node ? RequireValue(node, start) : null;
    }

    private ConditionNode? RequireCondition(SqlNode node, int start) =>
        node as ConditionNode ?? Fail<ConditionNode>(_tokens[start].Position, "expected a condition but found a value");

    private ValueNode? RequireValue(SqlNode node, int start) =>
        node as ValueNode ?? Fail<ValueNode>(_tokens[start].Position, "expected a value but found a condition");

    private SqlNode? ParseOperand()
    {
        var token = Current;
        switch (token.Kind)
        {
            case SqlTokenKind.Not:
                _index++;

                return Nested(static parser => parser.ParseCondition(Binding.Not)) is { } condition ? new NotNode(condition) : null;
            case SqlTokenKind.Minus when _tokens[_index + 1].Kind == SqlTokenKind.SmallestInt64Digits:
                _index += 2;

                return new ConstantNode(PropertyValue.FromInt64(long.MinValue));
            case SqlTokenKind.SmallestInt64Digits:
                return Fail<SqlNode>(token.Position, SqlLexer.OutOfRange);
            case SqlTokenKind.Plus or SqlTokenKind.Minus:
                _index++;

                return Nested(static parser => parser.ParseValue(Binding.Sign)) is { } value
                    ? new SignNode(value, token.Kind == SqlTokenKind.Minus)
                    : null;
            case SqlTokenKind.LeftParenthesis:
                _index++;

                return Nested(static parser => parser.Parse(Binding.Or)) is { } inner
                    && Expect(SqlTokenKind.RightParenthesis, "an operator or ')'") ? inner : null;
            case SqlTokenKind.Exists:
                _index++;

                return Expect(SqlTokenKind.LeftParenthesis, "'('")
                    && ParseProperty() is { } property
                    && Expect(SqlTokenKind.RightParenthesis, "')'") ? new ExistsNode(property) : null;
            case SqlTokenKind.Constant:
                _index++;

                return new ConstantNode(token.Value);
            case SqlTokenKind.True or SqlTokenKind.False:
                _index++;

                return new ConstantNode(PropertyValue.FromBoolean(token.Kind == SqlTokenKind.True));
            case SqlTokenKind.Null:
                _index++;

                return new ConstantNode(default);
            case SqlTokenKind.Parameter:
                return ParseParameter(token);
            case SqlTokenKind.Name when _tokens[_index + 1].Kind == SqlTokenKind.LeftParenthesis && IsFunction(token.Name!):
                return ParseFunction(token.Name!);
            case SqlTokenKind.Name or SqlTokenKind.DelimitedName:
                return ParseProperty();
            default:
                return FailExpected<SqlNode>("a value");
        }
    }

    /// <summary>Parses one level deeper, or fails when that is too deep.</summary>
    private T? Nested<T>(Func<SqlParser, T?> parse)
        where T : class
    {
        if (_depth == MaxDepth)
        {
            return Fail<T>(_tokens[_index - 1].Position, "the expression is nested more than 64 levels deep");
        }

        _depth++;
        var result = parse(this);
        _depth--;

        return result;
    }

    private ConstantNode? ParseParameter(SqlToken token)
    {
        if (!TryGetParameter(token.Name!, out var value))
        {
            return Fail<ConstantNode>(token.Position, $"the parameter {Quote(token)} has no value");
        }

        _index++;

        return new ConstantNode(value);
    }

    private bool TryGetParameter(string name, out PropertyValue value)
    {
        value = default;
        if (_parameters is null)
        {
            return false;
        }

        if (_parameters.TryGetValue(name, out value))
        {
            return true;
        }

        foreach (var (key, candidate) in _parameters)
        {
            if (string.Equals(key, name, StringComparison.OrdinalIgnoreCase))
            {
                value = candidate;

                return true;
            }
        }

        return false;
    }

    private static bool IsFunction(string name) => IsWord(name, "newid") || IsWord(name, "property") || IsWord(name, "p");

    private static bool IsWord(string name, string word) => string.Equals(name, word, StringComparison.OrdinalIgnoreCase);

    private ValueNode? ParseFunction(string name)
    {
        _index += 2;
        if (IsWord(name, "newid"))
        {
            return Expect(SqlTokenKind.RightParenthesis, "')'") ? new NewIdNode() : null;
        }

        return Nested(static parser => parser.ParseValue(Binding.Or)) is { } argument
            && Expect(SqlTokenKind.RightParenthesis, "an operator or ')'") ? new PropertyFunctionNode(argument) : null;
    }

    private PropertyNode? ParseProperty()
    {
        var isSystem = false;
        if (Current.Kind == SqlTokenKind.Name && _tokens[_index + 1].Kind == SqlTokenKind.Dot)
        {
            isSystem = IsWord(Current.Name!, "sys");
            if (!isSystem && !IsWord(Current.Name!, "user"))
            {
                return FailExpected<PropertyNode>("the scope 'sys' or 'user'");
            }

            _index += 2;
        }

        if (Current.Kind is not (SqlTokenKind.Name or SqlTokenKind.DelimitedName))
        {
            return FailExpected<PropertyNode>("the name of a property");
        }

        return new PropertyNode(_tokens[_index++].Name!, isSystem);
    }

    /// <summary>Parses the rest of a chain of AND or OR. A chain is one node, so its length does not add to the depth of the tree.</summary>
    private LogicalNode? ParseLogical(SqlNode first, int start, Binding binding)
    {
        if (RequireCondition(first, start) is not { } condition)
        {
            return null;
        }

        List<ConditionNode> operands = [condition];
        while (GetBinding(Current.Kind) == binding)
        {
            _index++;
            if (ParseCondition(binding + 1) is not { } operand)
            {
                return null;
            }

            operands.Add(operand);
        }

        return new LogicalNode([.. operands], isOr: binding == Binding.Or);
    }

    /// <summary>Parses the rest of a chain of operators on one level, from left to right. A chain is one node, as for AND and OR.</summary>
    private ArithmeticNode? ParseArithmetic(SqlNode first, int start, Binding binding)
    {
        if (RequireValue(first, start) is not { } value)
        {
            return null;
        }

        List<ArithmeticStep> steps = [];
        while (GetBinding(Current.Kind) == binding)
        {
            var kind = _tokens[_index++].Kind;
            if (ParseValue(binding + 1) is not { } operand)
            {
                return null;
            }

            steps.Add(new ArithmeticStep(kind, operand));
        }

        return new ArithmeticNode(value, [.. steps]);
    }

    private ConditionNode? ParseComparison(SqlNode left, int start)
    {
        if (RequireValue(left, start) is not { } value)
        {
            return null;
        }

        var kind = _tokens[_index++].Kind;
        if (kind == SqlTokenKind.Is)
        {
            return ParseIsNull(value, start);
        }

        var isNegated = kind == SqlTokenKind.Not;
        if (isNegated)
        {
            kind = Current.Kind;
            if (kind is not (SqlTokenKind.In or SqlTokenKind.Like))
            {
                return FailExpected<ConditionNode>("IN or LIKE");
            }

            _index++;
        }

        return kind switch
        {
            SqlTokenKind.In => ParseIn(value, isNegated),
            SqlTokenKind.Like => ParseLike(value, isNegated),
            _ => ParseValue(Binding.Comparison + 1) is { } right ? new ComparisonNode(kind, value, right) : null,
        };
    }

    private IsNullNode? ParseIsNull(ValueNode value, int start)
    {
        // The grammar allows only a property here, and a property in parentheses is an expression.
        if (value is not PropertyNode property || _tokens[start].Kind == SqlTokenKind.LeftParenthesis)
        {
            return Fail<IsNullNode>(_tokens[start].Position, "expected the name of a property before IS");
        }

        var isNegated = Current.Kind == SqlTokenKind.Not;
        if (isNegated)
        {
            _index++;
        }

        return Expect(SqlTokenKind.Null, isNegated ? "NULL" : "NULL or NOT NULL") ? new IsNullNode(property, isNegated) : null;
    }

    private InNode? ParseIn(ValueNode value, bool isNegated)
    {
        if (!Expect(SqlTokenKind.LeftParenthesis, "'('"))
        {
            return null;
        }

        List<ValueNode> items = [];
        do
        {
            if (Nested(static parser => parser.ParseValue(Binding.Or)) is not { } item)
            {
                return null;
            }

            items.Add(item);
        }
        while (TrySkip(SqlTokenKind.Comma));

        return Expect(SqlTokenKind.RightParenthesis, "an operator, ',' or ')'") ? new InNode(value, [.. items], isNegated) : null;
    }

    private LikeNode? ParseLike(ValueNode value, bool isNegated)
    {
        var patternPosition = Current.Position;
        if (ParseValue(Binding.Comparison + 1) is not { } pattern)
        {
            return null;
        }

        ValueNode? escape = null;
        var escapePosition = 0;
        if (TrySkip(SqlTokenKind.Escape))
        {
            escapePosition = Current.Position;
            escape = ParseValue(Binding.Comparison + 1);
            if (escape is null)
            {
                return null;
            }
        }

        var node = LikeNode.Create(value, pattern, escape, isNegated, out var error);

        return node ?? Fail<LikeNode>(error == LikePatternError.Escape ? escapePosition : patternPosition, LikePattern.Describe(error));
    }

    private bool TrySkip(SqlTokenKind kind)
    {
        if (Current.Kind != kind)
        {
            return false;
        }

        _index++;

        return true;
    }

    private bool Expect(SqlTokenKind kind, string expected)
    {
        if (TrySkip(kind))
        {
            return true;
        }

        FailExpected<SqlNode>(expected);

        return false;
    }

    private T? FailExpected<T>(string expected)
        where T : class =>
        Fail<T>(Current.Position, $"expected {expected} but found {Quote(Current)}");

    private T? Fail<T>(int position, string reason)
        where T : class
    {
        _error = new SqlSyntaxError(position, reason);

        return null;
    }

    private string Quote(SqlToken token) => token.Kind == SqlTokenKind.End
        ? "the end of the expression"
        : token.Length <= MaxQuotedLength
            ? string.Create(CultureInfo.InvariantCulture, $"'{_text.AsSpan(token.Position, token.Length)}'")
            : string.Create(CultureInfo.InvariantCulture, $"'{_text.AsSpan(token.Position, MaxQuotedLength)}...'");
}

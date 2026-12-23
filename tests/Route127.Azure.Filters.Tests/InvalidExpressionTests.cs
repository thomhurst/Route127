using System.Globalization;
using Route127.Azure.Broker;
using Route127.Tests.Shared.Fuzzing;

namespace Route127.Azure.Filters.Tests;

public class InvalidExpressionTests
{
    /// <summary>Together these have every token of the grammar.</summary>
    private static readonly string[][] ValidExpressions =
    [
        ["sys", ".", "Label", "=", "'a'"],
        ["user", ".", "[a]", "IS", "NOT", "NULL"],
        ["a", "IS", "NULL"],
        ["EXISTS", "(", "\"a\"", ")"],
        ["a", "NOT", "IN", "(", "1", ",", "2.5", ")"],
        ["a", "LIKE", "'a'", "ESCAPE", "'!'"],
        ["a", "NOT", "LIKE", "@p"],
        ["(", "a", "<>", "TRUE", ")"],
        ["a", ">", "1", "AND", "b", "<", "2", "OR", "NOT", "c", ">=", "FALSE"],
        ["a", "*", "2", "/", "b", "%", "c", "!=", "3"],
        ["newid", "(", ")", "<=", "property", "(", "a", ")"],
        ["p", "(", "'a'", ")", "=", "1"],
    ];

    /// <summary>Expressions that stay valid when the token at the index is removed, or repeated.</summary>
    private static readonly HashSet<(string Change, string Expression, int Index)> StillValid =
    [
        ("remove", "user . [a] IS NOT NULL", 4),
        ("remove", "a NOT IN ( 1 , 2.5 )", 1),
        ("remove", "a NOT LIKE @p", 1),
        ("remove", "newid ( ) <= property ( a )", 4),
        ("remove", "p ( 'a' ) = 1", 0),
        ("remove", "a > 1 AND b < 2 OR NOT c >= FALSE", 8),
        ("repeat", "a > 1 AND b < 2 OR NOT c >= FALSE", 8),
    ];

    [Test]
    [Arguments("Color = AND", 8, "expected a value but found 'AND'")]
    [Arguments("", 0, "expected a value but found the end of the expression")]
    [Arguments("   ", 3, "expected a value but found the end of the expression")]
    [Arguments("isUrgent AND x = 1", 0, "expected a condition but found a value")]
    [Arguments("x = 1 AND isUrgent", 10, "expected a condition but found a value")]
    [Arguments("TRUE", 0, "expected a condition but found a value")]
    [Arguments("NOT a", 4, "expected a condition but found a value")]
    [Arguments("(a = 1) = TRUE", 0, "expected a value but found a condition")]
    [Arguments("1 + (a = 1) = 2", 4, "expected a value but found a condition")]
    [Arguments("a = b = c", 0, "expected a value but found a condition")]
    [Arguments("a = 1 b", 6, "expected an operator or the end of the expression but found 'b'")]
    [Arguments("a = 1;", 5, "expected an operator or the end of the expression but found ';'")]
    [Arguments("a = ;", 4, "expected a value but found ';'")]
    [Arguments("a = 1)", 5, "expected an operator or the end of the expression but found ')'")]
    [Arguments("(a = 1", 6, "expected an operator or ')' but found the end of the expression")]
    [Arguments("a = 'x", 6, "expected a closing ' for the text that starts at position 4")]
    [Arguments("a = 'x''", 8, "expected a closing ' for the text that starts at position 4")]
    [Arguments("[a = 1", 6, "expected a closing ] for the text that starts at position 0")]
    [Arguments("\"a = 1", 6, "expected a closing \" for the text that starts at position 0")]
    [Arguments("a = @p", 4, "the parameter '@p' has no value")]
    [Arguments("a = @", 5, "expected the name of a parameter after '@'")]
    [Arguments("a = 9223372036854775808", 4, "the number is out of range")]
    [Arguments("a = +9223372036854775808", 5, "the number is out of range")]
    [Arguments("a = -(9223372036854775808)", 6, "the number is out of range")]
    [Arguments("a = 0 - 9223372036854775808", 8, "the number is out of range")]
    [Arguments("a = -9223372036854775809", 5, "the number is out of range")]
    [Arguments("a = 1.0E999", 4, "the number is out of range")]
    [Arguments("a = 1.", 6, "expected a digit after the decimal point")]
    [Arguments("a = 1E", 6, "expected a digit in the exponent")]
    [Arguments("a = 1x", 5, "expected the end of the number")]
    [Arguments("a = 1.5.2", 7, "expected the end of the number")]
    [Arguments("a # 1", 2, "found a character that is not allowed here")]
    [Arguments("_a = 1", 0, "found a character that is not allowed here")]
    [Arguments("other.a = 1", 0, "expected the scope 'sys' or 'user' but found 'other'")]
    [Arguments("sys.and = 1", 4, "expected the name of a property but found 'and'")]
    [Arguments("set = 1", 0, "expected a value but found 'set'")]
    [Arguments("other(1) = 1", 5, "expected an operator but found '('")]
    [Arguments("newid(1) = 1", 6, "expected ')' but found '1'")]
    [Arguments("a NOT = 1", 6, "expected IN or LIKE but found '='")]
    [Arguments("a IN ()", 6, "expected a value but found ')'")]
    [Arguments("1 IS NULL", 0, "expected the name of a property before IS")]
    [Arguments("(a) IS NULL", 0, "expected the name of a property before IS")]
    [Arguments("a IS 1", 5, "expected NULL or NOT NULL but found '1'")]
    [Arguments("EXISTS(1)", 7, "expected the name of a property but found '1'")]
    [Arguments("a LIKE 'x' ESCAPE ''", 18, "the escape string must have exactly one character")]
    [Arguments("a LIKE 'x' ESCAPE '!!'", 18, "the escape string must have exactly one character")]
    [Arguments("a LIKE 'x' ESCAPE 1", 18, "the escape string must have exactly one character")]
    [Arguments("a LIKE b ESCAPE '!!'", 16, "the escape string must have exactly one character")]
    [Arguments("a LIKE 'x!y' ESCAPE '!'", 7, "the escape character must be followed by '%', '_' or itself")]
    [Arguments("a LIKE 'x!' ESCAPE '!'", 7, "the escape character must be followed by '%', '_' or itself")]
    public async Task Error_names_the_position_and_the_reason(string expression, int position, string reason)
    {
        await Assert.That(Rules.TryCompile(expression).Error)
            .IsEqualTo(new BrokerError(BrokerErrorCode.InvalidArgument, $"Invalid filter expression at position {position}: {reason}."));
    }

    [Test]
    public async Task Every_token_is_needed_once()
    {
        foreach (var tokens in ValidExpressions)
        {
            var valid = string.Join(' ', tokens);
            await Assert.That(TryCompile(tokens).IsSuccess).IsTrue().Because(valid);

            for (var i = 0; i < tokens.Length; i++)
            {
                await Check("remove", valid, i, [.. tokens[..i], .. tokens[(i + 1)..]]);
                await Check("repeat", valid, i, [.. tokens[..i], tokens[i], .. tokens[i..]]);
            }
        }

        static async Task Check(string change, string valid, int index, string[] tokens)
        {
            var result = TryCompile(tokens);
            var changed = string.Join(' ', tokens);
            await Assert.That(result.IsSuccess).IsEqualTo(StillValid.Contains((change, valid, index))).Because(changed);
            if (!result.IsSuccess)
            {
                await AssertHasPosition(result.Error, changed);
            }
        }

        static BrokerResult<IRuleEvaluator> TryCompile(string[] tokens) => Rules.TryCompile(string.Join(' ', tokens), ("@p", "x"));
    }

    [Test]
    public async Task Expression_has_a_maximum_length()
    {
        var longest = "a = '".PadRight(SqlParser.MaxLength - 1, 'x') + "'";

        await Assert.That(Rules.TryCompile(longest).IsSuccess).IsTrue();
        await Assert.That(Rules.TryCompile(longest + " ").Error.Detail)
            .IsEqualTo("Invalid filter expression at position 1024: the expression is longer than 1,024 characters.");
    }

    [Test]
    [Arguments("(", "1 = 1", ")")]
    [Arguments("(", "1", ") = 1")]
    [Arguments("NOT ", "1 = 1", "")]
    [Arguments("-", "1", " = 1")]
    [Arguments("p(", "a", ") = 1")]
    public async Task Expression_has_a_maximum_depth(string open, string inner, string close)
    {
        await Assert.That(Nest(SqlParser.MaxDepth).IsSuccess).IsTrue();

        var error = Nest(SqlParser.MaxDepth + 1).Error;
        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.InvalidArgument);
        await Assert.That(error.Detail!).Contains("the expression is nested more than 64 levels deep");

        BrokerResult<IRuleEvaluator> Nest(int depth)
        {
            var end = close.StartsWith(')') ? new string(')', depth) + close[1..] : close;

            return Rules.TryCompile(string.Concat(Enumerable.Repeat(open, depth)) + inner + end);
        }
    }

    [Test]
    public async Task Deepest_and_longest_expressions_fit_on_a_small_stack()
    {
        // Each level of the first one uses as many levels of the grammar as fit in the length.
        string[] expressions =
        [
            "(" + Repeat("1=2 OR 1=1 AND(", 63) + "1=1" + new string(')', 64),
            Repeat("1+1*(", 64) + "1" + new string(')', 64) + ">1",
            "1 IN(" + Repeat("1+1*-(", 31) + "1" + new string(')', 31) + ",1)",
            "1" + Repeat("+1", 510) + ">1",
            "1=1" + Repeat(" OR 1=1", 145),
            "1=1" + Repeat(" AND 1=1", 127),
            "a IN(1" + Repeat(",1", 508) + ")",
        ];
        var outcomes = new List<string>();
        Exception? failure = null;
        var thread = new Thread(
            () =>
            {
                try
                {
                    foreach (var expression in expressions)
                    {
                        var result = Rules.TryCompile(expression);
                        outcomes.Add(result.IsSuccess ? result.Value.Evaluate(Rules.Message(("a", 1))).Outcome.ToString() : result.Error.Detail!);
                    }
                }
                catch (Exception exception)
                {
                    failure = exception;
                }
            },
            maxStackSize: 256 * 1024);
        thread.Start();
        thread.Join();

        await Assert.That(failure).IsNull();
        await Assert.That(expressions.Max(expression => expression.Length)).IsLessThanOrEqualTo(SqlParser.MaxLength);
        await Assert.That(outcomes.Count).IsEqualTo(expressions.Length);
        await Assert.That(outcomes.Where(outcome => outcome != nameof(RuleOutcome.Match))).IsEmpty();

        static string Repeat(string text, int count) => string.Concat(Enumerable.Repeat(text, count));
    }

    [Test]
    public async Task Random_expressions_never_throw_or_hang()
    {
        const string Characters = "aA1 .,()[]'\"@%_-+*/<>=!#\0\uD83D\uDE00é\t";
        var random = new Random(127);
        var fragments = ValidExpressions.SelectMany(tokens => tokens).Distinct().ToArray();
        var message = Rules.Message(("a", "sys.x"), ("b", 5), ("c", true), ("Label", null));
        var start = ProcessorTime.OfCurrentThread;
        for (var i = 0; i < 100_000; i++)
        {
            var expression = (i % 3) switch
            {
                0 => new string([.. Enumerable.Range(0, random.Next(40)).Select(_ => Characters[random.Next(Characters.Length)])]),
                1 => string.Join(' ', Enumerable.Range(0, random.Next(15)).Select(_ => fragments[random.Next(fragments.Length)])),
                _ => Mutate(string.Join(' ', ValidExpressions[random.Next(ValidExpressions.Length)])),
            };

            try
            {
                var result = Rules.TryCompile(expression, ("@p", "x%"));
                if (result.IsSuccess)
                {
                    result.Value.Evaluate(message);
                }
                else if (!HasPosition(result.Error, expression))
                {
                    Assert.Fail($"The error for '{expression}' has no valid position: {result.Error.Detail}");
                }
            }
            catch (Exception exception) when (exception is not TUnit.Assertions.Exceptions.AssertionException)
            {
                Assert.Fail($"'{expression}' threw {exception}");
            }
        }

        // The loop stays on one thread. Far above what it needs, so this fails only when the time for one expression explodes.
        await Assert.That(ProcessorTime.OfCurrentThread - start).IsLessThan(TimeSpan.FromMinutes(1));

        string Mutate(string valid)
        {
            var characters = valid.ToList();
            for (var change = random.Next(1, 4); change > 0; change--)
            {
                var index = random.Next(characters.Count);
                switch (random.Next(3))
                {
                    case 0 when characters.Count > 1:
                        characters.RemoveAt(index);
                        break;
                    case 1:
                        characters.Insert(index, Characters[random.Next(Characters.Length)]);
                        break;
                    default:
                        characters[index] = Characters[random.Next(Characters.Length)];
                        break;
                }
            }

            return new string([.. characters]);
        }
    }

    private static async Task AssertHasPosition(BrokerError error, string expression)
    {
        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.InvalidArgument);
        await Assert.That(HasPosition(error, expression)).IsTrue().Because($"{expression}: {error.Detail}");
    }

    private static bool HasPosition(BrokerError error, string expression)
    {
        const string Prefix = "Invalid filter expression at position ";
        if (error.Detail is not { } detail || !detail.StartsWith(Prefix, StringComparison.Ordinal))
        {
            return false;
        }

        var number = detail[Prefix.Length..detail.IndexOf(':', StringComparison.Ordinal)];

        return int.TryParse(number, NumberStyles.None, CultureInfo.InvariantCulture, out var position) && position <= expression.Length;
    }
}

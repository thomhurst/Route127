using System.Globalization;
using Route127.Azure.Broker;
using Route127.Tests.Shared.Fuzzing;

namespace Route127.Azure.Filters.Tests;

public class InvalidActionTests
{
    /// <summary>Together these have every token of the grammar for actions.</summary>
    private static readonly string[][] ValidActions =
    [
        ["SET", "a", "=", "1", ";", "REMOVE", "b"],
        ["SET", "a", "=", "'x'", ",", "SET", "b", "=", "TRUE"],
        ["SET", "sys", ".", "Label", "=", "@p"],
        ["REMOVE", "user", ".", "[a]"],
        ["SET", "\"a\"", "=", "(", "-", "b", "+", "2.5", ")", "*", "c"],
        ["SET", "a", "=", "newid", "(", ")", ";", "SET", "b", "=", "property", "(", "'a'", ")"],
        ["SET", "a", "=", "NULL"],
    ];

    /// <summary>Actions that stay valid when the token at the index is removed, or repeated.</summary>
    private static readonly HashSet<(string Change, string Action, int Index)> StillValid =
    [
        ("remove", "SET a = 1 ; REMOVE b", 4),
        ("remove", "SET a = 'x' , SET b = TRUE", 4),
        ("remove", "SET \"a\" = ( - b + 2.5 ) * c", 4),
        ("remove", "SET \"a\" = ( - b + 2.5 ) * c", 5),
        ("repeat", "SET \"a\" = ( - b + 2.5 ) * c", 4),
        ("repeat", "SET \"a\" = ( - b + 2.5 ) * c", 6),
        ("remove", "SET a = newid ( ) ; SET b = property ( 'a' )", 6),
        ("remove", "SET a = newid ( ) ; SET b = property ( 'a' )", 10),
    ];

    [Test]
    [Arguments("", 0, "expected SET or REMOVE but found the end of the expression")]
    [Arguments(";", 0, "expected SET or REMOVE but found ';'")]
    [Arguments("a = 1", 0, "expected SET or REMOVE but found 'a'")]
    [Arguments("SET", 3, "expected the name of a property but found the end of the expression")]
    [Arguments("SET a", 5, "expected '=' but found the end of the expression")]
    [Arguments("SET a = ", 8, "expected a value but found the end of the expression")]
    [Arguments("SET a = 1,", 10, "expected SET or REMOVE but found the end of the expression")]
    [Arguments("SET a = 1;;", 10, "expected SET or REMOVE but found ';'")]
    [Arguments("SET a = 1, b = 2", 11, "expected SET or REMOVE but found 'b'")]
    [Arguments("SET a = 1)", 9, "expected SET or REMOVE but found ')'")]
    [Arguments("SET a = (1", 10, "expected an operator or ')' but found the end of the expression")]
    [Arguments("SET a = 'x", 10, "expected a closing ' for the text that starts at position 8")]
    [Arguments("SET [a = 1", 10, "expected a closing ] for the text that starts at position 4")]
    [Arguments("SET \"a = 1", 10, "expected a closing \" for the text that starts at position 4")]
    [Arguments("SET a = b = 1", 8, "expected a value but found a condition")]
    [Arguments("SET a = EXISTS(b)", 8, "expected a value but found a condition")]
    [Arguments("SET a = @q", 8, "the parameter '@q' has no value")]
    [Arguments("SET @p = 1", 4, "expected the name of a property but found '@p'")]
    [Arguments("SET set = 1", 4, "expected the name of a property but found 'set'")]
    [Arguments("SET other.a = 1", 4, "expected the scope 'sys' or 'user' but found 'other'")]
    [Arguments("SET property('a') = 1", 12, "expected '=' but found '('")]
    [Arguments("REMOVE", 6, "expected the name of a property but found the end of the expression")]
    [Arguments("REMOVE a = 1", 9, "expected SET or REMOVE but found '='")]
    [Arguments("REMOVE sys.Label", 7, "expected an application property, because a system property cannot be removed")]
    [Arguments("REMOVE sys.Colour", 7, "expected an application property, because a system property cannot be removed")]
    [Arguments("SET a = 1; SET sys.DeliveryCount = 1", 15, "expected a system property that an action can set")]
    public async Task Error_names_the_position_and_the_reason(string action, int position, string reason)
    {
        await Assert.That(Rules.TryCompileAction(action, ("@p", 1)).Error)
            .IsEqualTo(new BrokerError(BrokerErrorCode.InvalidArgument, $"Invalid action expression at position {position}: {reason}."));
    }

    [Test]
    [Arguments("ViaPartitionKey")]
    [Arguments("DeadLetterSource")]
    [Arguments("DeliveryCount")]
    [Arguments("EnqueuedSequenceNumber")]
    [Arguments("SequenceNumber")]
    [Arguments("EnqueuedTimeUtc")]
    [Arguments("ExpiresAtUtc")]
    [Arguments("LockedUntilUtc")]
    [Arguments("locktoken")]
    public async Task System_property_of_the_broker_cannot_be_set(string name)
    {
        await Assert.That(Rules.TryCompileAction($"SET sys.{name} = NULL").Error.Detail)
            .IsEqualTo("Invalid action expression at position 4: expected a system property that an action can set.");
    }

    [Test]
    public async Task Every_token_is_needed_once()
    {
        foreach (var tokens in ValidActions)
        {
            var valid = string.Join(' ', tokens);
            await Assert.That(Rules.TryCompileAction(valid, ("@p", "x")).IsSuccess).IsTrue().Because(valid);

            for (var i = 0; i < tokens.Length; i++)
            {
                await Check("remove", valid, i, [.. tokens[..i], .. tokens[(i + 1)..]]);
                await Check("repeat", valid, i, [.. tokens[..i], tokens[i], .. tokens[i..]]);
            }
        }

        static async Task Check(string change, string valid, int index, string[] tokens)
        {
            var changed = string.Join(' ', tokens);
            var result = Rules.TryCompileAction(changed, ("@p", "x"));
            await Assert.That(result.IsSuccess).IsEqualTo(StillValid.Contains((change, valid, index))).Because($"{change} {index}: {changed}");
            if (!result.IsSuccess)
            {
                await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.InvalidArgument);
                await Assert.That(HasPosition(result.Error, changed)).IsTrue().Because($"{changed}: {result.Error.Detail}");
            }
        }
    }

    [Test]
    public async Task Action_has_a_maximum_length()
    {
        var longest = "SET a = '".PadRight(SqlParser.MaxLength - 1, 'x') + "'";

        await Assert.That(Rules.TryCompileAction(longest).IsSuccess).IsTrue();
        await Assert.That(Rules.TryCompileAction(longest + " ").Error.Detail)
            .IsEqualTo("Invalid action expression at position 1024: the expression is longer than 1,024 characters.");
    }

    [Test]
    public async Task Action_has_a_maximum_number_of_statements()
    {
        var most = string.Concat(Enumerable.Range(0, SqlParser.MaxStatements).Select(i => $"SET a{i:00} = 1;"));

        await Assert.That(Rules.TryCompileAction(most).Value!.Evaluate(Rules.Message()).Changes!.Count).IsEqualTo(32);
        await Assert.That(Rules.TryCompileAction(most + "REMOVE b").Error.Detail)
            .IsEqualTo($"Invalid action expression at position {most.Length}: the action has more than 32 statements.");
    }

    [Test]
    [Arguments("(", ")")]
    [Arguments("-", "")]
    [Arguments("p(", ")")]
    public async Task Action_has_a_maximum_depth(string open, string close)
    {
        await Assert.That(Nest(SqlParser.MaxDepth).IsSuccess).IsTrue();
        await Assert.That(Nest(SqlParser.MaxDepth + 1).Error).IsEqualTo(new BrokerError(
            BrokerErrorCode.InvalidArgument,
            $"Invalid action expression at position {8 + (open.Length * SqlParser.MaxDepth) + (open.Length - 1)}: "
            + "the expression is nested more than 64 levels deep."));

        BrokerResult<IRuleEvaluator> Nest(int depth) => Rules.TryCompileAction(
            $"SET a = {string.Concat(Enumerable.Repeat(open, depth))}1{string.Concat(Enumerable.Repeat(close, depth))}");
    }

    [Test]
    public async Task Deepest_and_longest_actions_fit_on_a_small_stack()
    {
        string[] actions =
        [
            "SET a = " + Repeat("1+1*(", 64) + "1" + new string(')', 64),
            "SET a = " + Repeat("1+1*-(", 32) + "1" + new string(')', 32),
            "SET a = 1" + Repeat("+1", 500),
        ];
        var outcomes = new List<string>();
        Exception? failure = null;
        var thread = new Thread(
            () =>
            {
                try
                {
                    foreach (var action in actions)
                    {
                        var result = Rules.TryCompileAction(action);
                        outcomes.Add(result.IsSuccess ? result.Value.Evaluate(Rules.Message()).Outcome.ToString() : result.Error.Detail!);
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
        await Assert.That(outcomes.Count).IsEqualTo(actions.Length);
        await Assert.That(outcomes.Where(outcome => outcome != nameof(RuleOutcome.Match))).IsEmpty();

        static string Repeat(string text, int count) => string.Concat(Enumerable.Repeat(text, count));
    }

    [Test]
    public async Task Random_actions_never_throw_or_hang()
    {
        const string Characters = "aA1 .,;()[]'\"@%_-+*/<>=!#\0\uD83D\uDE00é\t";
        var random = new Random(31);
        var fragments = ValidActions.SelectMany(tokens => tokens).Distinct().ToArray();
        var message = Rules.Message(("a", TimeSpan.Zero), ("b", 5), ("c", new Uri("http://example.com")));
        var start = ProcessorTime.OfCurrentThread;
        for (var i = 0; i < 100_000; i++)
        {
            var action = (i % 3) switch
            {
                0 => new string([.. Enumerable.Range(0, random.Next(40)).Select(_ => Characters[random.Next(Characters.Length)])]),
                1 => string.Join(' ', Enumerable.Range(0, random.Next(15)).Select(_ => fragments[random.Next(fragments.Length)])),
                _ => Mutate(string.Join(' ', ValidActions[random.Next(ValidActions.Length)])),
            };

            string? problem = null;
            try
            {
                var result = Rules.TryCompileAction(action, ("@p", "x"));
                if (result.IsSuccess)
                {
                    result.Value.Evaluate(message);
                }
                else if (!HasPosition(result.Error, action))
                {
                    problem = $"has no valid position: {result.Error.Detail}";
                }
            }
            catch (Exception exception)
            {
                problem = $"threw {exception}";
            }

            if (problem is not null)
            {
                Assert.Fail($"'{action}' {problem}");
            }
        }

        // The loop stays on one thread. Far above what it needs, so this fails only when the time for one action explodes.
        await Assert.That(ProcessorTime.OfCurrentThread - start).IsLessThan(TimeSpan.FromMinutes(1));

        string Mutate(string valid)
        {
            var characters = valid.ToList();
            for (var change = random.Next(1, 4); change > 0; change--)
            {
                var index = random.Next(characters.Count);
                switch (random.Next(3))
                {
                    case 0:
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

    private static bool HasPosition(BrokerError error, string action)
    {
        const string Prefix = "Invalid action expression at position ";
        if (error.Detail is not { } detail || !detail.StartsWith(Prefix, StringComparison.Ordinal))
        {
            return false;
        }

        var number = detail[Prefix.Length..detail.IndexOf(':', StringComparison.Ordinal)];

        return int.TryParse(number, NumberStyles.None, CultureInfo.InvariantCulture, out var position) && position <= action.Length;
    }
}

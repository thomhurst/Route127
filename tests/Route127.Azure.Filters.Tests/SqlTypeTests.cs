using Route127.Azure.Broker;

namespace Route127.Azure.Filters.Tests;

/// <summary>What the operators do with each type.</summary>
public class SqlTypeTests
{
    private static readonly DateTimeOffset Noon = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);

    private static readonly (string Name, object? Value)[] Values =
    [
        ("@int", 10),
        ("@long", 10L),
        ("@max", long.MaxValue),
        ("@min", long.MinValue),
        ("@nan", double.NaN),
        ("@noon", Noon),
        ("@later", Noon.AddHours(1)),
        ("@lastTime", DateTimeOffset.MaxValue),
        ("@hour", TimeSpan.FromHours(1)),
        ("@twoHours", TimeSpan.FromHours(2)),
        ("@longest", TimeSpan.MaxValue),
        ("@guid", Guid.Parse("0B9A1C4E-3A55-4B7E-8A43-6F0A5B1F7C11")),
        ("@otherGuid", Guid.Empty),
        ("@uri", new Uri("https://example.com/a")),
        ("@otherUri", new Uri("https://example.com/b")),
        ("@binary", new byte[] { 1 }),
        ("@broken", new PropertyValue { Kind = PropertyValueKind.String }),
        ("@undefined", new PropertyValue { Kind = (PropertyValueKind)200 }),
    ];

    [Test]
    // Integers of both sizes
    [Arguments("5 / 2 = 2", "true")]
    [Arguments("-5 / 2 = -2", "true")]
    [Arguments("7 % 4 = 3", "true")]
    [Arguments("@int = 10", "true")]
    [Arguments("@int = @long", "true")]
    [Arguments("@int / 4 = 2", "true")]
    [Arguments("@max - 1 < @max", "true")]
    [Arguments("9223372036854775807 = @max", "true")]
    [Arguments("-9223372036854775808 = @min", "true")]
    [Arguments("- 9223372036854775808 = @min", "true")]
    [Arguments("@min IN (0, -9223372036854775808)", "true")]
    [Arguments("0 + -9223372036854775808 = @min", "true")]
    [Arguments("-9223372036854775808 / 2 = -4611686018427387904", "true")]
    [Arguments("--9223372036854775808 = 0", "error")]
    [Arguments("@max + 1 = 0", "error")]
    [Arguments("@min - 1 = 0", "error")]
    [Arguments("@max * 2 = 0", "error")]
    [Arguments("-@min = 0", "error")]
    [Arguments("@min / -1 = 0", "error")]
    [Arguments("@min % -1 = 0", "true")]
    [Arguments("8 / -1 = -8", "true")]
    [Arguments("1 / 0 = 0", "error")]
    [Arguments("1 % 0 = 0", "error")]
    // Integer and Double
    [Arguments("5 / 2.0 = 2.5", "true")]
    [Arguments("@int = 10.0", "true")]
    [Arguments("9007199254740993 = 9007199254740992.0", "true")]
    [Arguments("3 > 2.08", "true")]
    [Arguments("2 > 2.08", "false")]
    [Arguments("7.5 % 2 = 1.5", "true")]
    [Arguments("1.5 - 0.5 = 1", "true")]
    [Arguments("101.5E5 = 10150000", "true")]
    [Arguments("0.5E-2 = 0.005", "true")]
    [Arguments("5e+1 = 50", "true")]
    [Arguments("1 / 0.0 > @max", "true")]
    [Arguments("-1.5 < 0", "true")]
    [Arguments("@nan = @nan", "false")]
    [Arguments("@nan <> @nan", "true")]
    [Arguments("@nan <= 1", "false")]
    // Strings
    [Arguments("'a' = 'a'", "true")]
    [Arguments("'a' = 'A'", "false")]
    [Arguments("'a' <> 'A'", "true")]
    [Arguments("'a' != 'a'", "false")]
    [Arguments("'B' < 'a'", "true")]
    [Arguments("'a' < 'ab'", "true")]
    [Arguments("'b' >= 'a'", "true")]
    [Arguments("'' = ''", "true")]
    [Arguments("'a' + 'b' = 'ab'", "error")]
    [Arguments("-'a' = 'a'", "error")]
    // Boolean, Guid and Uri
    [Arguments("TRUE = true", "true")]
    [Arguments("TRUE <> FALSE", "true")]
    [Arguments("TRUE > FALSE", "unknown")]
    [Arguments("TRUE + TRUE = 2", "error")]
    [Arguments("@guid = @guid", "true")]
    [Arguments("@guid = @otherGuid", "false")]
    [Arguments("@guid > @otherGuid", "unknown")]
    [Arguments("@uri = @uri", "true")]
    [Arguments("@uri <> @otherUri", "true")]
    [Arguments("@uri < @otherUri", "unknown")]
    // DateTime and TimeSpan
    [Arguments("@later > @noon", "true")]
    [Arguments("@later <= @noon", "false")]
    [Arguments("@twoHours >= @hour", "true")]
    [Arguments("@hour = @twoHours", "false")]
    [Arguments("@later - @noon = @hour", "true")]
    [Arguments("@noon + @hour = @later", "true")]
    [Arguments("@later - @hour = @noon", "true")]
    [Arguments("@hour + @hour = @twoHours", "true")]
    [Arguments("@twoHours - @hour = @hour", "true")]
    [Arguments("-@hour < @hour", "true")]
    [Arguments("@noon + @noon = @noon", "error")]
    [Arguments("@hour + @noon = @later", "error")]
    [Arguments("@hour * 2 = @twoHours", "error")]
    [Arguments("@lastTime + @hour = @noon", "error")]
    [Arguments("@noon - @longest = @noon", "error")]
    [Arguments("@longest + @hour = @hour", "error")]
    [Arguments("-@noon = @noon", "error")]
    // Different types
    [Arguments("'1' = 1", "unknown")]
    [Arguments("'1' <> 1", "unknown")]
    [Arguments("TRUE = 1", "unknown")]
    [Arguments("@noon = @hour", "unknown")]
    [Arguments("@guid = '0b9a1c4e-3a55-4b7e-8a43-6f0a5b1f7c11'", "unknown")]
    [Arguments("'1' IN (1)", "unknown")]
    [Arguments("1 LIKE '1'", "unknown")]
    [Arguments("'1' LIKE 1", "unknown")]
    [Arguments("'1' + 1 = 2", "error")]
    // Values that the operators do not know
    [Arguments("@binary = @binary", "unknown")]
    [Arguments("@binary + 1 = 1", "error")]
    [Arguments("@broken = 'a'", "unknown")]
    [Arguments("@broken LIKE '%'", "unknown")]
    [Arguments("@undefined = @undefined", "unknown")]
    public async Task Operator(string condition, string expected)
    {
        await Assert.That(Rules.GetTruth(condition, null, Values)).IsEqualTo(expected);
    }

    [Test]
    [Arguments("=", false, true, false)]
    [Arguments("<>", true, false, true)]
    [Arguments("!=", true, false, true)]
    [Arguments(">", false, false, true)]
    [Arguments(">=", false, true, true)]
    [Arguments("<", true, false, false)]
    [Arguments("<=", true, true, false)]
    public async Task Comparison_of_a_property_with_10(string comparison, bool nine, bool ten, bool eleven)
    {
        var integer = Rules.Compile($"Quantity {comparison} 10");
        var number = Rules.Compile($"Quantity {comparison} 10.0");

        foreach (var rule in new[] { integer, number })
        {
            await Assert.That(IsMatch(rule, 9)).IsEqualTo(nine);
            await Assert.That(IsMatch(rule, 10L)).IsEqualTo(ten);
            await Assert.That(IsMatch(rule, 11)).IsEqualTo(eleven);
        }

        static bool IsMatch(IRuleEvaluator rule, object quantity) =>
            rule.Evaluate(Rules.Message(("Quantity", quantity))).Outcome == RuleOutcome.Match;
    }
}

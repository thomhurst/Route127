using Route127.Azure.Broker;

namespace Route127.Azure.Filters.Tests;

public class LikeTests
{
    [Test]
    [Arguments("Code LIKE 'order-%'", new[] { "order-", "order-123" }, new[] { "preorder-123", "Order-1" })]
    [Arguments("Code LIKE '%-complete'", new[] { "-complete", "order-complete" }, new[] { "order-complete-extra" })]
    [Arguments("Code LIKE '%order%'", new[] { "order", "preorder-1" }, new[] { "ord-er" })]
    [Arguments("Code LIKE 'item-_'", new[] { "item-A" }, new[] { "item-", "item-AB" })]
    [Arguments("Code LIKE '%'", new[] { "", "a" }, new string[0])]
    [Arguments("Code LIKE '%%'", new[] { "", "a" }, new string[0])]
    [Arguments("Code LIKE ''", new[] { "" }, new[] { "a" })]
    [Arguments("Code LIKE '_%'", new[] { "a", "ab" }, new[] { "" })]
    [Arguments("Code LIKE 'plain'", new[] { "plain" }, new[] { "Plain", "plain " })]
    [Arguments("Code NOT LIKE 'test-%'", new[] { "order-123" }, new[] { "test-1" })]
    [Arguments("Code LIKE '%!%%' ESCAPE '!'", new[] { "%", "discount%code" }, new[] { "discount10code" })]
    [Arguments("Code LIKE 'order!_%' ESCAPE '!'", new[] { "order_", "order_123" }, new[] { "orderX123" })]
    [Arguments("Code LIKE 'folder!!%' ESCAPE '!'", new[] { "folder!", "folder!archive" }, new[] { "folderarchive" })]
    [Arguments("Code LIKE 'ABC\\%' ESCAPE '\\'", new[] { "ABC%" }, new[] { "ABCD" })]
    [Arguments("Code LIKE 'a%%_b' ESCAPE '%'", new[] { "a%xb" }, new[] { "axxb" })]
    [Arguments("Code LIKE '%ab%ab_'", new[] { "ababx", "abxababx", "abababx" }, new[] { "abx", "abab" })]
    [Arguments("Code LIKE 'a%b%c'", new[] { "abc", "axbxc", "abcbc" }, new[] { "ab", "acb" })]
    public async Task Like(string expression, string[] matches, string[] others)
    {
        var constant = Rules.Compile(expression);

        foreach (var code in matches)
        {
            await Assert.That(constant.Evaluate(Rules.Message(("Code", code))).Outcome).IsEqualTo(RuleOutcome.Match);
        }

        foreach (var code in others)
        {
            await Assert.That(constant.Evaluate(Rules.Message(("Code", code))).Outcome).IsEqualTo(RuleOutcome.NoMatch);
        }

        await Assert.That(constant.Evaluate(Rules.Message()).Outcome).IsEqualTo(RuleOutcome.NoMatch);
    }

    [Test]
    public async Task Pattern_and_escape_string_can_come_from_the_message()
    {
        var rule = Rules.Compile("Code LIKE Pattern ESCAPE [Escape]");

        await Assert.That(Evaluate("50%", "50!%", "!")).IsEqualTo(RuleOutcome.Match);
        await Assert.That(Evaluate("500", "50!%", "!")).IsEqualTo(RuleOutcome.NoMatch);
        await Assert.That(Evaluate("50%", "50!%", "!!")).IsEqualTo(RuleOutcome.Error);
        await Assert.That(Evaluate("50%", "50!%", "")).IsEqualTo(RuleOutcome.Error);
        await Assert.That(Evaluate("50%", "50!%", 1)).IsEqualTo(RuleOutcome.Error);
        await Assert.That(Evaluate("50%", "5!0%", "!")).IsEqualTo(RuleOutcome.Error);
        await Assert.That(Evaluate("50%", "50%!", "!")).IsEqualTo(RuleOutcome.Error);
        await Assert.That(Evaluate("a%", "a%%", "%")).IsEqualTo(RuleOutcome.Match);
        await Assert.That(Evaluate("a", "a%%", "%")).IsEqualTo(RuleOutcome.NoMatch);
        await Assert.That(Evaluate(5, "5%", "!")).IsEqualTo(RuleOutcome.NoMatch);
        await Assert.That(Evaluate(5, "5!0", "!")).IsEqualTo(RuleOutcome.Error);

        RuleOutcome Evaluate(object code, string pattern, object escape) =>
            rule.Evaluate(Rules.Message(("Code", code), ("Pattern", pattern), ("Escape", escape))).Outcome;
    }

    [Test]
    public async Task Pattern_is_limited_wherever_it_comes_from()
    {
        var longest = new string('_', LikePattern.MaxLength);
        var tooLong = longest + "_";
        var rule = Rules.Compile("Code LIKE Pattern");

        await Assert.That(rule.Evaluate(Rules.Message(("Code", longest), ("Pattern", longest))).Outcome).IsEqualTo(RuleOutcome.Match);
        await Assert.That(rule.Evaluate(Rules.Message(("Code", longest), ("Pattern", tooLong))).Outcome).IsEqualTo(RuleOutcome.Error);
        await Assert.That(Rules.TryCompile("Code LIKE @pattern", ("@pattern", longest)).IsSuccess).IsTrue();
        await Assert.That(Rules.TryCompile("Code LIKE @pattern", ("@pattern", tooLong)).Error)
            .IsEqualTo(new BrokerError(
                BrokerErrorCode.InvalidArgument, "Invalid filter expression at position 10: the pattern is longer than 1,024 characters."));
    }

    [Test]
    public void Matching_agrees_with_a_simple_recursive_definition()
    {
        var random = new Random(22);
        for (var i = 0; i < 40_000; i++)
        {
            char? escape = random.Next(4) switch
            {
                0 => '!',
                1 => '%',
                2 => '_',
                _ => null,
            };
            var pattern = CreateText("ab_%!", 7);
            var text = CreateText("ab%_!", 9);
            var expected = IsMatch(pattern, escape, text);
            var compiled = LikePattern.Create(pattern, escape, out var compileError)?.IsMatch(text);
            var direct = LikePattern.IsMatch(pattern, escape, text, out var error);

            if (error != compileError || compiled != (error == LikePatternError.None ? expected : null) || (compiled ?? false) != direct)
            {
                Assert.Fail($"'{text}' LIKE '{pattern}' ESCAPE '{escape}' should be {expected}, but is {compiled} compiled and {direct} direct.");
            }
        }

        string CreateText(string characters, int maximum) =>
            new([.. Enumerable.Range(0, random.Next(maximum + 1)).Select(_ => characters[random.Next(characters.Length)])]);

        // Only for valid patterns.
        static bool IsMatch(ReadOnlySpan<char> pattern, char? escape, ReadOnlySpan<char> text) =>
            pattern.IsEmpty ? text.IsEmpty
            : pattern[0] == escape ? pattern.Length > 1 && !text.IsEmpty && pattern[1] == text[0] && IsMatch(pattern[2..], escape, text[1..])
            : pattern[0] == '%' ? IsMatch(pattern[1..], escape, text) || (!text.IsEmpty && IsMatch(pattern, escape, text[1..]))
            : !text.IsEmpty && (pattern[0] == '_' || pattern[0] == text[0]) && IsMatch(pattern[1..], escape, text[1..]);
    }
}

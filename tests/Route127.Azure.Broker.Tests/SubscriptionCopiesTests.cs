using Route127.Testing;
using Route127.Tests.Shared;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>The tables "Copies" and "When a rule fails to evaluate" of https://github.com/thomhurst/Route127/issues/21.</summary>
public class SubscriptionCopiesTests
{
    private const string None = "(none)";

    private readonly FakeMessagePropertyReaderFactory _properties = new();
    private readonly FakeMessageRewriter _rewriter;
    private readonly EncodedMessage _message;
    private TopicReservation _reservation = new(TestSize.Create(), long.MaxValue);

    public SubscriptionCopiesTests()
    {
        _rewriter = new FakeMessageRewriter(_properties);
        _message = _properties.SetProperties(
            TestMessages.CreateText(),
            new FakeMessagePropertyReader(new Dictionary<string, PropertyValue> { ["Color"] = PropertyValue.FromString("red") }));
    }

    [Test]
    public async Task No_rules_give_no_copy()
    {
        await Assert.That(GetCopies()).IsEmpty();
    }

    [Test]
    public async Task No_matching_rule_gives_no_copy()
    {
        await Assert.That(GetCopies(Rule("a", FakeRuleEvaluator.MatchNone()), Rule("b", FakeRuleEvaluator.MatchNone()))).IsEmpty();
        await Assert.That(_rewriter.Rewrites).IsEmpty();
    }

    [Test]
    [Arguments(1)]
    [Arguments(5)]
    public async Task Matching_rules_without_actions_give_one_unchanged_copy(int matches)
    {
        var rules = Enumerable.Range(0, matches).Select(i => Rule($"r{i}", FakeRuleEvaluator.MatchAll()))
            .Append(Rule("z", FakeRuleEvaluator.MatchNone())).ToArray();

        var copy = GetCopies(rules).Single();

        await Assert.That(copy.Message).IsSameReferenceAs(_message);
        await Assert.That(copy.DeadLetterReason).IsNull();
        await Assert.That(copy.DeadLetterDescription).IsNull();
        await Assert.That(_rewriter.Rewrites).IsEmpty();
    }

    [Test]
    public async Task Five_matching_rules_of_which_two_have_actions_give_three_copies()
    {
        // The rules with actions surround the others, so the order of the copies is not that of the rules.
        var copies = GetCopies(
            Rule("a", Set("Color", "blue")),
            Rule("b", FakeRuleEvaluator.MatchAll()),
            Rule("c", FakeRuleEvaluator.MatchAll()),
            Rule("d", FakeRuleEvaluator.MatchAll()),
            Rule("e", Set("Size", "large")));

        await Assert.That(copies.Count).IsEqualTo(3);
        await Assert.That(copies[0].Message).IsSameReferenceAs(_message);
        await Assert.That(copies.All(copy => copy.DeadLetterReason is null)).IsTrue();
        await Assert.That(copies.Select(copy => Get(copy, "RuleName"))).IsEquivalentTo([None, "a", "e"], CollectionOrdering.Matching);

        // Each change is on its own copy only.
        await Assert.That(copies.Select(copy => Get(copy, "Color"))).IsEquivalentTo(["red", "blue", "red"], CollectionOrdering.Matching);
        await Assert.That(copies.Select(copy => Get(copy, "Size"))).IsEquivalentTo([None, None, "large"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Only_a_rule_with_an_action_gives_no_unchanged_copy()
    {
        var copy = GetCopies(Rule("a", Set("Color", "blue"))).Single();

        await Assert.That(copy.Message).IsNotSameReferenceAs(_message);
        await Assert.That(_rewriter.Rewrites.Single().Original).IsSameReferenceAs(_message);
    }

    [Test]
    public async Task Action_that_changes_nothing_gives_its_own_copy()
    {
        var copies = GetCopies(
            Rule("a", FakeRuleEvaluator.MatchAll()),
            Rule("b", new FakeRuleEvaluator(_ => new RuleEvaluation(RuleOutcome.Match, [], null))));

        await Assert.That(copies.Select(copy => Get(copy, "RuleName"))).IsEquivalentTo([None, "b"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Rule_name_wins_over_an_action_that_sets_it()
    {
        await Assert.That(Get(GetCopies(Rule("a", Set("RuleName", "other"))).Single(), "RuleName")).IsEqualTo("a");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Failing_rule_is_dead_lettered_when_the_subscription_asks_for_it(bool actionFailed)
    {
        var rule = Rule("a", FakeRuleEvaluator.Failing("no such property", actionFailed));

        await AssertDeadLettered(GetCopies(rule).Single(), "Rule 'a': no such property");
        await Assert.That(GetCopies(deadLetterOnError: false, rule)).IsEmpty();
        await Assert.That(_rewriter.Rewrites).IsEmpty();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Failing_rule_does_not_affect_the_rules_that_match(bool actionFailed)
    {
        StoredRule[] rules =
        [
            Rule("a", FakeRuleEvaluator.Failing("no such property", actionFailed)),
            Rule("b", Set("Color", "blue")),
            Rule("c", FakeRuleEvaluator.MatchAll()),
        ];

        var copies = GetCopies(rules);
        await Assert.That(copies.Count).IsEqualTo(3);
        await AssertMatches(copies);
        await AssertDeadLettered(copies[2], "Rule 'a': no such property");

        copies = GetCopies(deadLetterOnError: false, rules);
        await Assert.That(copies.Count).IsEqualTo(2);
        await AssertMatches(copies);

        async Task AssertMatches(List<SubscriptionCopy> all)
        {
            await Assert.That(all[0]).IsEqualTo(new SubscriptionCopy(_message));
            await Assert.That(Get(all[1], "RuleName")).IsEqualTo("b");
            await Assert.That(all[1].DeadLetterReason).IsNull();
        }
    }

    [Test]
    public async Task Several_failing_rules_give_one_dead_lettered_copy_with_the_first_error()
    {
        var copies = GetCopies(
            Rule("a", FakeRuleEvaluator.MatchNone()),
            Rule("b", FakeRuleEvaluator.Failing("first", actionFailed: true)),
            Rule("c", FakeRuleEvaluator.Failing("second")));

        await AssertDeadLettered(copies.Single(), "Rule 'b': first");
    }

    [Test]
    public async Task Rewriter_that_throws_counts_as_a_failing_action()
    {
        var rewriter = new CallbackRewriter();
        rewriter.OnApply = () =>
        {
            if (rewriter.Calls == 1)
            {
                throw new ArgumentException("too many properties");
            }
        };
        StoredRule[] rules =
        [
            Rule("a", Set("Color", "blue")),
            Rule("b", Set("Color", "green")),
            Rule("c", FakeRuleEvaluator.MatchAll()),
        ];
        var copies = new List<SubscriptionCopy>();

        var published = Publish();
        SubscriptionCopies.Add(ref published, rules, deadLetterOnError: true, rewriter, ref _reservation, copies);

        await Assert.That(rewriter.Calls).IsEqualTo(2);
        await Assert.That(copies.Count).IsEqualTo(3);
        await Assert.That(copies[0]).IsEqualTo(new SubscriptionCopy(_message));
        await Assert.That(copies[1].Message).IsNotSameReferenceAs(_message);
        await Assert.That(copies[1].DeadLetterReason).IsNull();
        await AssertDeadLettered(copies[2], "Rule 'a': too many properties");
    }

    [Test]
    public async Task Changes_that_the_rewriter_refuses_count_as_a_failing_action()
    {
        var rewriter = new CallbackRewriter { Error = new BrokerError(BrokerErrorCode.InvalidArgument, "too many properties") };
        var copies = new List<SubscriptionCopy>();
        var published = Publish();

        SubscriptionCopies.Add(
            ref published, [Rule("a", Set("Color", "blue"))], deadLetterOnError: true, rewriter, ref _reservation, copies);

        await AssertDeadLettered(copies.Single(), "Rule 'a': too many properties");
    }

    [Test]
    public async Task Rewriter_that_throws_gives_no_copy_when_errors_are_not_dead_lettered()
    {
        var rewriter = new CallbackRewriter { OnApply = () => throw new ArgumentException("too many properties") };
        var copies = new List<SubscriptionCopy>();
        var published = Publish();

        SubscriptionCopies.Add(
            ref published, [Rule("a", Set("Color", "blue"))], deadLetterOnError: false, rewriter, ref _reservation, copies);

        await Assert.That(rewriter.Calls).IsEqualTo(1);
        await Assert.That(copies).IsEmpty();
    }

    [Test]
    public async Task Rules_get_the_reader_of_the_caller()
    {
        var reader = _properties.Create(_message);
        var seen = new List<IMessagePropertyReader>();
        var evaluator = FakeRuleEvaluator.MatchWhen(properties =>
        {
            seen.Add(properties);
            return true;
        });

        var published = Publish();
        SubscriptionCopies.Add(
            ref published, [Rule("a", evaluator), Rule("b", evaluator)], deadLetterOnError: true, _rewriter, ref _reservation, []);

        await Assert.That(seen.Count).IsEqualTo(2);
        await Assert.That(seen.All(properties => ReferenceEquals(properties, reader))).IsTrue();
    }

    [Test]
    public async Task Copies_are_added_after_those_of_other_subscriptions()
    {
        var other = new SubscriptionCopy(TestMessages.CreateText("other"));
        List<SubscriptionCopy> copies = [other];
        var published = Publish();

        SubscriptionCopies.Add(
            ref published, [Rule("a", Set("Color", "blue")), Rule("b", FakeRuleEvaluator.MatchAll())],
            deadLetterOnError: true, _rewriter, ref _reservation, copies);

        await Assert.That(copies.Count).IsEqualTo(3);
        await Assert.That(copies[0]).IsEqualTo(other);
        await Assert.That(copies[1]).IsEqualTo(new SubscriptionCopy(_message));
        await Assert.That(Get(copies[2], "RuleName")).IsEqualTo("a");
    }

    [Test]
    public async Task Rule_that_matches_everything_needs_no_evaluation_unless_it_has_an_action()
    {
        var evaluator = Set("Color", "blue");
        var action = new RuleAction("SET Color = 'blue'");

        var plain = GetCopies(new StoredRule(new RuleDescription("a", new TrueFilter()), evaluator)).Single();
        var changed = GetCopies(new StoredRule(new RuleDescription("a", new TrueFilter(), action), evaluator)).Single();

        await Assert.That(plain).IsEqualTo(new SubscriptionCopy(_message));
        await Assert.That(Get(changed, "Color")).IsEqualTo("blue");
    }

    [Test]
    public async Task Copy_has_the_session_and_time_to_live_that_an_action_set()
    {
        var published = new PublishedMessage(_message, new SendOptions { SessionId = "old" }, _properties);
        var evaluator = FakeRuleEvaluator.MatchAll(
            new PropertyChange("SessionId", IsSystem: true, IsRemoval: false, PropertyValue.FromString("new")),
            new PropertyChange("TimeToLive", IsSystem: true, IsRemoval: false, PropertyValue.FromTimeSpan(TimeSpan.FromMinutes(1))));
        var copies = new List<SubscriptionCopy>();

        SubscriptionCopies.Add(
            ref published, [Rule("a", evaluator), Rule("b", FakeRuleEvaluator.MatchAll())], deadLetterOnError: true, _rewriter,
            ref _reservation, copies);

        await Assert.That(copies.Select(copy => $"{copy.SessionId} {copy.TimeToLive}"))
            .IsEquivalentTo(["old ", "new 00:01:00"], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Copy_has_the_time_to_live_of_the_sender_until_an_action_clears_it()
    {
        var timeToLive = TimeSpan.FromMinutes(1);
        _properties.SetProperties(_message, new FakeMessagePropertyReader(system: new Dictionary<string, PropertyValue>
        {
            ["TimeToLive"] = PropertyValue.FromTimeSpan(timeToLive),
        }));
        var published = new PublishedMessage(_message, new SendOptions { TimeToLive = timeToLive }, _properties);
        var clear = FakeRuleEvaluator.MatchAll(new PropertyChange("TimeToLive", IsSystem: true, IsRemoval: true, default));
        var copies = new List<SubscriptionCopy>();

        SubscriptionCopies.Add(
            ref published, [Rule("a", FakeRuleEvaluator.MatchAll()), Rule("b", Set("Color", "blue")), Rule("c", clear)],
            deadLetterOnError: true, _rewriter, ref _reservation, copies);

        await Assert.That(copies.Select(copy => copy.TimeToLive))
            .IsEquivalentTo(new TimeSpan?[] { timeToLive, timeToLive, null }, CollectionOrdering.Matching);
    }

    [Test]
    public async Task Copy_has_no_time_to_live_when_the_message_never_expires()
    {
        // Its header has a value, but the decoder gives none to the broker.
        _properties.SetProperties(_message, new FakeMessagePropertyReader(system: new Dictionary<string, PropertyValue>
        {
            ["TimeToLive"] = PropertyValue.FromTimeSpan(TimeSpan.FromMilliseconds(uint.MaxValue)),
        }));

        await Assert.That(GetCopies(Rule("a", Set("Color", "blue"))).Single().TimeToLive).IsNull();
    }

    [Test]
    public async Task Action_that_sets_a_session_id_that_is_too_long_fails()
    {
        var evaluator = FakeRuleEvaluator.MatchAll(
            new PropertyChange("SessionId", IsSystem: true, IsRemoval: false, PropertyValue.FromString(new string('x', 129))));

        await AssertDeadLettered(GetCopies(Rule("a", evaluator)).Single(), "Rule 'a': A session id can have at most 128 characters.");
    }

    [Test]
    public async Task Default_rule_allocates_nothing()
    {
        var description = new RuleDescription("$Default", new TrueFilter());
        StoredRule[] rules = [new StoredRule(description, new FakeRuleCompiler().Compile(description).Value!)];
        var published = Publish();
        var copies = new List<SubscriptionCopy>();

        var allocated = Allocations.Measure(() =>
        {
            copies.Clear();
            SubscriptionCopies.Add(ref published, rules, deadLetterOnError: true, _rewriter, ref _reservation, copies);
        });

        await Assert.That(allocated).IsEqualTo(0);
        await Assert.That(copies.Single().Message).IsSameReferenceAs(_message);
    }

    private static StoredRule Rule(string name, IRuleEvaluator evaluator) => new(new RuleDescription(name, new SqlFilter("fake")), evaluator);

    private static FakeRuleEvaluator Set(string name, string value) =>
        FakeRuleEvaluator.MatchAll(new PropertyChange(name, IsSystem: false, IsRemoval: false, PropertyValue.FromString(value)));

    private PublishedMessage Publish() => new(_message, default, _properties);

    private List<SubscriptionCopy> GetCopies(params StoredRule[] rules) => GetCopies(deadLetterOnError: true, rules);

    private List<SubscriptionCopy> GetCopies(bool deadLetterOnError, params StoredRule[] rules)
    {
        var copies = new List<SubscriptionCopy>();
        var published = Publish();
        SubscriptionCopies.Add(ref published, rules, deadLetterOnError, _rewriter, ref _reservation, copies);

        return copies;
    }

    /// <summary>Returns the text of an application property of a copy, or <see cref="None"/>.</summary>
    private string Get(SubscriptionCopy copy, string name) =>
        _properties.Create(copy.Message).TryGetUser(name, out var value) ? (string)value.Reference! : None;

    private async Task AssertDeadLettered(SubscriptionCopy copy, string description)
    {
        await Assert.That(copy.Message).IsSameReferenceAs(_message);
        await Assert.That(copy.DeadLetterReason).IsEqualTo("FilterException");
        await Assert.That(copy.DeadLetterDescription).IsEqualTo(description);
        await Assert.That(Get(copy, "RuleName")).IsEqualTo(None);
    }
}

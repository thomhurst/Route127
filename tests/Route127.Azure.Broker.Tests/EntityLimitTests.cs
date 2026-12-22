using System.Collections;

namespace Route127.Azure.Broker.Tests;

/// <summary>
/// The documented limits on the number of entities and filters.
/// https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
/// </summary>
public class EntityLimitTests
{
    [Test]
    public async Task Namespace_has_at_most_10000_queues_and_topics()
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        for (var i = 1; i < 10_000; i++)
        {
            fixture.CreateQueue($"queue{i}");
        }

        await Assert.That(CreateQueue("another")).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(fixture.Namespace.CreateTopic(new TopicDescription("another")).Error.Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(CreateQueue("queue1")).IsEqualTo(BrokerErrorCode.EntityAlreadyExists);
        await Assert.That(fixture.Broker.TryGetEntity("another", out _)).IsFalse();

        BrokerFixture.Require(fixture.Namespace.DeleteQueue("queue1"));
        await Assert.That(CreateQueue("another")).IsEqualTo(BrokerErrorCode.None);

        BrokerErrorCode CreateQueue(string name) => fixture.Namespace.CreateQueue(new QueueDescription(name)).Error.Code;
    }

    [Test]
    public async Task Topic_has_at_most_2000_subscriptions()
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        fixture.CreateTopic("other");

        // Correlation filters, so that the limit on SQL filters is not the one that is reached.
        var rule = new RuleDescription("rule", new CorrelationFilter());
        for (var i = 0; i < 2_000; i++)
        {
            fixture.CreateSubscription(name: $"sub{i}", rule: rule);
        }

        await Assert.That(Create("another")).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(Create("sub1")).IsEqualTo(BrokerErrorCode.EntityAlreadyExists);
        await Assert.That(fixture.Namespace.GetRuntimeInfo("topic")!.Value.SubscriptionCount).IsEqualTo(2_000);
        fixture.CreateSubscription("other", rule: rule);

        BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "sub1"));
        await Assert.That(Create("another")).IsEqualTo(BrokerErrorCode.None);

        BrokerErrorCode Create(string name) =>
            fixture.Namespace.CreateSubscription(new SubscriptionDescription("topic", name), rule).Error.Code;
    }

    [Test]
    public async Task Topic_has_at_most_2000_sql_filters_over_all_subscriptions()
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        fixture.CreateSubscription(name: "first");
        fixture.CreateSubscription(name: "second");
        for (var i = 2; i < 2_000; i++)
        {
            BrokerFixture.Require(CreateRule(i % 2 == 0 ? "first" : "second", $"rule{i}", new SqlFilter("1 = 1")));
        }

        // True and false filters count too, also the rule that comes with a new subscription.
        await Assert.That(CreateRule("first", "another", new FalseFilter()).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(fixture.Namespace.CreateSubscription(new SubscriptionDescription("topic", "third"), null).Error.Code)
            .IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(CreateRule("first", "rule2", new TrueFilter()).Code).IsEqualTo(BrokerErrorCode.EntityAlreadyExists);

        // The other kind has its own limit, and a rule can change without needing more room.
        BrokerFixture.Require(CreateRule("first", "correlation", new CorrelationFilter()));
        BrokerFixture.Require(UpdateRule("rule2", new TrueFilter()));
        await Assert.That(UpdateRule("correlation", new TrueFilter()).Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        await Assert.That(fixture.Namespace.GetRule("topic", "first", "correlation")!.Filter).IsTypeOf<CorrelationFilter>();

        BrokerFixture.Require(fixture.Namespace.DeleteRule("topic", "second", "rule3"));
        BrokerFixture.Require(UpdateRule("correlation", new TrueFilter()));

        BrokerError CreateRule(string subscription, string name, RuleFilter filter) =>
            fixture.Namespace.CreateRule("topic", subscription, new RuleDescription(name, filter));

        BrokerError UpdateRule(string name, RuleFilter filter) =>
            fixture.Namespace.UpdateRule("topic", "first", new RuleDescription(name, filter));
    }

    [Test]
    public async Task Topic_has_at_most_100000_correlation_filters_over_all_subscriptions()
    {
        var fixture = new BrokerFixture();
        fixture.CreateTopic();
        for (var i = 0; i < 100; i++)
        {
            fixture.CreateSubscription(name: $"sub{i}", rule: new RuleDescription("rule0", new CorrelationFilter()));
            for (var j = 1; j < 1_000; j++)
            {
                BrokerFixture.Require(CreateRule($"sub{i}", $"rule{j}"));
            }
        }

        await Assert.That(CreateRule("sub0", "another").Code).IsEqualTo(BrokerErrorCode.QuotaExceeded);
        BrokerFixture.Require(fixture.Namespace.DeleteSubscription("topic", "sub99"));
        await Assert.That(CreateRule("sub0", "another").Code).IsEqualTo(BrokerErrorCode.None);

        BrokerError CreateRule(string subscription, string name) =>
            fixture.Namespace.CreateRule("topic", subscription, new RuleDescription(name, new CorrelationFilter()));
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Update_applies_a_window_that_another_update_changed_during_its_validation(bool isQueue)
    {
        var fixture = new BrokerFixture();
        fixture.CreateQueue("entity" + (isQueue ? "" : "-unused"));
        fixture.CreateTopic("entity" + (isQueue ? "-unused" : ""));
        var requested = TimeSpan.FromMinutes(10);
        Update(requested, null);

        // Validation reads the access rules after the broker has compared the window with the current one.
        var result = Update(requested, new CallbackRules(() => Update(TimeSpan.FromMinutes(20), null)));

        await Assert.That(result).IsEqualTo(requested);

        TimeSpan? Update(TimeSpan window, IReadOnlyList<AuthorizationRule>? rules) => isQueue
            ? BrokerFixture.Require(fixture.Namespace.UpdateQueue(new QueueDescription("entity")
            {
                DuplicateDetectionHistoryTimeWindow = window, AuthorizationRules = rules,
            })).DuplicateDetectionHistoryTimeWindow
            : BrokerFixture.Require(fixture.Namespace.UpdateTopic(new TopicDescription("entity")
            {
                DuplicateDetectionHistoryTimeWindow = window, AuthorizationRules = rules,
            })).DuplicateDetectionHistoryTimeWindow;
    }

    /// <summary>An empty list that runs an action when it is first read.</summary>
    private sealed class CallbackRules(Action onFirstRead) : IReadOnlyList<AuthorizationRule>
    {
        private Action? _onFirstRead = onFirstRead;

        public int Count
        {
            get
            {
                Interlocked.Exchange(ref _onFirstRead, null)?.Invoke();
                return 0;
            }
        }

        public AuthorizationRule this[int index] => throw new ArgumentOutOfRangeException(nameof(index));

        public IEnumerator<AuthorizationRule> GetEnumerator() => Enumerable.Empty<AuthorizationRule>().GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
    }
}

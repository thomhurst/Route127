using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

public class TransactionTopicTests
{
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Every_subscription_gets_its_copies_at_the_commit(bool commits)
    {
        var fixture = new TransactionFixture();
        var first = fixture.Entities.Subscribe("topic", "first");
        var second = fixture.Entities.Subscribe("topic", "second");
        var locked = fixture.SendAndLock(first, "topic");
        var transaction = fixture.Begin();

        fixture.Send("topic", transaction, "1");
        fixture.Send("topic", transaction, "2");
        await Assert.That(TransactionFixture.Settle(first, locked, transaction)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(TransactionFixture.Bodies(second)).IsEquivalentTo(["body"]);
        await Assert.That(fixture.Entities.GetInfo("topic").SizeInBytes).IsEqualTo(4);
        fixture.End(transaction, commits);

        await Assert.That(TransactionFixture.Bodies(first))
            .IsEquivalentTo(commits ? (string[])["1", "2"] : ["body"], CollectionOrdering.Matching);
        await Assert.That(TransactionFixture.Bodies(second))
            .IsEquivalentTo(commits ? (string[])["body", "1", "2"] : ["body"], CollectionOrdering.Matching);
        if (commits)
        {
            await Assert.That(ForwardingFixture.Peek(second).Select(message => message.EnqueuedSequenceNumber))
                .IsEquivalentTo([1L, 2, 3], CollectionOrdering.Matching);
        }
    }

    [Test]
    public async Task Subscriptions_and_rules_of_the_commit_apply()
    {
        var topic = new TopicFixture();
        var removed = topic.Subscribe("removed");
        var changed = topic.Subscribe("changed", ("none", FakeRuleEvaluator.MatchNone()));
        var transactions = topic.Broker.Broker.Transactions;
        var transaction = BrokerFixture.Require(transactions.Begin(topic));
        BrokerFixture.Require(topic.Topic.Enqueue(TestMessages.CreateText("1"), default, transaction).Error);
        var added = topic.Subscribe("added");
        BrokerFixture.Require(topic.Namespace.DeleteSubscription("topic", "removed"));
        BrokerFixture.Require(topic.Namespace.CreateRule("topic", "changed", topic.CreateRule("red", TopicFixture.Set("color", "red"))));

        BrokerFixture.Require(transactions.Discharge(transaction, fail: false));

        await Assert.That(TopicFixture.Peek(added).Length).IsEqualTo(1);
        await Assert.That(topic.Get(TopicFixture.Peek(changed).Single(), "color")).IsEqualTo("red");
        await Assert.That(removed.GetContent().Count).IsEqualTo(0);
    }

    [Test]
    public async Task Failing_rules_and_missing_sessions_dead_letter_only_their_copies()
    {
        var topic = new TopicFixture();
        var used = topic.Broker.Memory.UsedInBytes;
        var plain = topic.Subscribe("plain");
        var failing = topic.Subscribe("failing", ("bad", FakeRuleEvaluator.Failing("broken")));
        var throwing = topic.Subscribe("throwing", ("defect", new FakeRuleEvaluator(_ => throw new InvalidOperationException("defect"))));
        var sessions = topic.Subscribe(new SubscriptionDescription("topic", "sessions") { RequiresSession = true });
        var transactions = topic.Broker.Broker.Transactions;
        var transaction = BrokerFixture.Require(transactions.Begin(topic));
        BrokerFixture.Require(topic.Topic.Enqueue(TestMessages.CreateText("1"), default, transaction).Error);

        BrokerFixture.Require(transactions.Discharge(transaction, fail: false));

        await Assert.That(TopicFixture.Peek(plain).Length).IsEqualTo(1);
        foreach (var subscription in (MessageEntity[])[failing, throwing, sessions])
        {
            await Assert.That(subscription.GetContent().Count).IsEqualTo(0);
            await Assert.That(TopicFixture.Peek(subscription.DeadLetterQueue!).Length).IsEqualTo(1);
        }

        BrokerFixture.Require(topic.Namespace.DeleteTopic("topic"));
        await Assert.That(topic.Broker.Memory.UsedInBytes).IsEqualTo(used);
    }

    [Test]
    public async Task Size_of_a_transaction_is_not_visible()
    {
        var fixture = new TransactionFixture();
        fixture.Entities.Subscribe("topic", "sub");
        var transaction = fixture.Begin();
        fixture.Send("topic", transaction, "12345");
        fixture.Send("topic", transaction, "123", new SendOptions { ScheduledEnqueueTime = fixture.Broker.Clock.GetUtcNow().AddHours(1) });

        await Assert.That(fixture.Entities.GetInfo("topic").SizeInBytes).IsEqualTo(0);
        fixture.End(transaction, commits: true);
        await Assert.That(fixture.Entities.GetInfo("topic").SizeInBytes).IsEqualTo(8);
    }
}

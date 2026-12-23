using Microsoft.Extensions.Time.Testing;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>An empty broker on a clock that the test controls, with short forms of the calls that most tests make.</summary>
internal sealed class BrokerFixture
{
    public BrokerFixture(
        IRuleCompiler? ruleCompiler = null, IMessageRewriter? rewriter = null, long memoryBudgetInBytes = long.MaxValue)
    {
        Timers = new RecordingTimers(Clock);
        Broker = new Broker(
            new BrokerClocks(Timers, new FakeTimeProvider()), rewriter ?? new FakeMessageRewriter(Properties), Properties,
            ruleCompiler ?? CreateRuleCompiler(), memoryBudgetInBytes: memoryBudgetInBytes);
    }

    public FakeTimeProvider Clock { get; } = new(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero));

    /// <summary>The timers of all entities. Each is created when its entity first locks or schedules a message, or stores one that expires.</summary>
    public RecordingTimers Timers { get; }

    public FakeMessagePropertyReaderFactory Properties { get; } = new();

    public Broker Broker { get; }

    public INamespaceManager Namespace => Broker.Namespace;

    public MemoryBudget Memory => Broker.Memory;

    public QueueDescription CreateQueue(string name = "queue") => Require(Namespace.CreateQueue(new QueueDescription(name)));

    public TopicDescription CreateTopic(string name = "topic") => Require(Namespace.CreateTopic(new TopicDescription(name)));

    public SubscriptionDescription CreateSubscription(string topic = "topic", string name = "sub", RuleDescription? rule = null) =>
        Require(Namespace.CreateSubscription(new SubscriptionDescription(topic, name), rule));

    public IMessageEntity GetEntity(string path = "queue") =>
        Broker.TryGetEntity(path, out var entity) ? entity : throw new InvalidOperationException($"There is no entity {path}.");

    public static IMessageRewriter CreateRewriter() => new FakeMessageRewriter(new FakeMessagePropertyReaderFactory());

    /// <summary>Accepts every rule. All filters match, except the false filter.</summary>
    public static IRuleCompiler CreateRuleCompiler() => new FakeRuleCompiler(rule => new BrokerResult<IRuleEvaluator>(
        default, rule.Filter is FalseFilter ? FakeRuleEvaluator.MatchNone() : FakeRuleEvaluator.MatchAll()));

    public static T Require<T>(BrokerResult<T> result)
        where T : notnull =>
        result.IsSuccess ? result.Value : throw new InvalidOperationException(result.Error.ToString());

    public static void Require(BrokerError error)
    {
        if (!error.IsSuccess)
        {
            throw new InvalidOperationException(error.ToString());
        }
    }

    public static BrokerError Send(IMessageEntity entity, string body = "body") =>
        entity.Enqueue(TestMessages.CreateText(body), default).Error;

    /// <summary>Sends a message to a queue, or to the topic of a subscription.</summary>
    public BrokerError SendTo(IMessageEntity entity) =>
        Send(entity.Kind == EntityKind.Subscription ? GetEntity(entity.Path[..entity.Path.IndexOf('/', StringComparison.Ordinal)]) : entity);

    public static long[] Peek(IMessageEntity entity)
    {
        var destination = new OutgoingDelivery[100];

        return destination[..Require(entity.Peek(0, sessionId: null, destination))].Numbers();
    }

    public static (RecordingDeliverySink Sink, IConsumer Consumer) Receive(
        IMessageEntity entity, uint credit, ReceiveMode mode = ReceiveMode.ReceiveAndDelete)
    {
        var sink = new RecordingDeliverySink();
        var consumer = Require(entity.AddConsumer(sink, new ConsumerOptions(mode)));
        consumer.UpdateCredit(credit, drain: false);

        return (sink, consumer);
    }
}

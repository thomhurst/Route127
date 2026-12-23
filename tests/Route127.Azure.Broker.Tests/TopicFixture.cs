using System.Buffers;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>A topic whose subscriptions have rules that the test evaluates.</summary>
internal sealed class TopicFixture
{
    private readonly Dictionary<string, IRuleEvaluator> _evaluators = [];

    public TopicFixture(
        IMessageRewriter? rewriter = null, Func<TopicDescription, TopicDescription>? change = null, long memoryBudgetInBytes = long.MaxValue)
    {
        Broker = new BrokerFixture(
            new FakeRuleCompiler(rule => new BrokerResult<IRuleEvaluator>(
                default, rule.Filter is SqlFilter filter ? _evaluators[filter.Expression] : FakeRuleEvaluator.MatchAll())),
            rewriter, memoryBudgetInBytes);
        var topic = new TopicDescription("topic");
        BrokerFixture.Require(Broker.Namespace.CreateTopic(change?.Invoke(topic) ?? topic));
        Topic = (TopicEntity)Broker.GetEntity("topic");
    }

    public BrokerFixture Broker { get; }

    public TopicEntity Topic { get; }

    public INamespaceManager Namespace => Broker.Namespace;

    public static FakeRuleEvaluator Set(string name, string value, bool isSystem = false) =>
        FakeRuleEvaluator.MatchAll(new PropertyChange(name, isSystem, IsRemoval: false, PropertyValue.FromString(value)));

    /// <summary>Creates a subscription with these rules only. Without any, it has the default rule.</summary>
    public MessageEntity Subscribe(string name, params (string Name, IRuleEvaluator Evaluator)[] rules) =>
        Subscribe(new SubscriptionDescription("topic", name), rules);

    public MessageEntity Subscribe(SubscriptionDescription description, params (string Name, IRuleEvaluator Evaluator)[] rules)
    {
        BrokerFixture.Require(Namespace.CreateSubscription(
            description, rules.Length == 0 ? null : CreateRule(rules[0].Name, rules[0].Evaluator)));
        foreach (var (name, evaluator) in rules.Skip(1))
        {
            BrokerFixture.Require(Namespace.CreateRule("topic", description.Name, CreateRule(name, evaluator)));
        }

        return (MessageEntity)Broker.GetEntity($"topic/Subscriptions/{description.Name}");
    }

    public RuleDescription CreateRule(string name, IRuleEvaluator evaluator)
    {
        var expression = $"fake {_evaluators.Count}";
        _evaluators[expression] = evaluator;

        return new RuleDescription(name, new SqlFilter(expression));
    }

    public long Send(EncodedMessage? message = null, string? sessionId = null)
    {
        var result = Topic.Enqueue(message ?? TestMessages.CreateText(), new SendOptions { SessionId = sessionId });
        BrokerFixture.Require(result.Error);

        return result.SequenceNumber;
    }

    /// <summary>Returns the text of an application property, or null.</summary>
    public string? Get(in OutgoingDelivery delivery, string name) =>
        Broker.Properties.Create(delivery.Message).TryGetUser(name, out var value) ? (string?)value.Reference : null;

    public static OutgoingDelivery[] Peek(MessageEntity entity)
    {
        var destination = new OutgoingDelivery[1000];

        return destination[..BrokerFixture.Require(entity.Peek(0, sessionId: null, destination))];
    }

    /// <summary>Creates a message that claims a size without using the memory. Its bytes cannot be read.</summary>
    public static EncodedMessage CreateLarge(int megabytes) => new(new UnreadableMemory().Claim(megabytes * 1024 * 1024), default);

    private sealed class UnreadableMemory : MemoryManager<byte>
    {
        public Memory<byte> Claim(int length) => CreateMemory(length);

        public override Span<byte> GetSpan() => throw new NotSupportedException();

        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
        }
    }
}

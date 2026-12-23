using BenchmarkDotNet.Attributes;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Azure.Protocol;

namespace Route127.Bench.Micro.Broker;

/// <summary>
/// Sends the sample message to a topic whose subscriptions have rules that read it or change it. Every subscription has a
/// receiver that takes the message at once, so nothing piles up.
/// </summary>
public class RuleBenchmarks
{
    private const int ManySubscriptions = 100;

    private readonly EncodedMessage _message =
        MessageDecoder.TryDecode(SampleMessage.Encode(), addMissingId: false, out var item, out var error)
            ? item.Message
            : throw new InvalidOperationException($"The sample message is refused: {error}");

    private IMessageEntity _topic = null!;

    [GlobalSetup(Target = nameof(SetProperty))]
    public void CreateSetProperty() => CreateTopic(1, _ => Action("SET tenant = 'fabrikam'"));

    [GlobalSetup(Target = nameof(SetSystemProperties))]
    public void CreateSetSystemProperties() => CreateTopic(1, _ => Action("SET sys.Label = 'urgent'; SET sys.TimeToLive = '00:10:00'"));

    [GlobalSetup(Target = nameof(SetComputedProperties))]
    public void CreateSetComputedProperties() =>
        CreateTopic(1, _ => Action("SET next = attempt + 1; SET origin = tenant; SET sys.CorrelationId = sys.MessageId; REMOVE attempt"));

    [GlobalSetup(Target = nameof(FilterOnSameProperties))]
    public void CreateFilterOnSameProperties() => CreateTopic(
        ManySubscriptions,
        _ => new RuleDescription("rule", new SqlFilter("tenant = 'contoso' AND sys.ContentType = 'application/json' AND attempt < 5")));

    [GlobalSetup(Target = nameof(FilterOnDifferentProperties))]
    public void CreateFilterOnDifferentProperties() =>
        CreateTopic(ManySubscriptions, i => new RuleDescription("rule", new SqlFilter($"missing{i} IS NULL")));

    /// <summary>One subscription. The action replaces one application property.</summary>
    [Benchmark]
    public long SetProperty() => Publish();

    /// <summary>One subscription. The action changes two sections of the message, besides the name of the rule.</summary>
    [Benchmark]
    public long SetSystemProperties() => Publish();

    /// <summary>One subscription. The four statements of the action read the message too.</summary>
    [Benchmark]
    public long SetComputedProperties() => Publish();

    /// <summary>100 subscriptions whose filters read the same three properties.</summary>
    [Benchmark]
    public long FilterOnSameProperties() => Publish();

    /// <summary>100 subscriptions whose filters each read another property, which the message does not have.</summary>
    [Benchmark]
    public long FilterOnDifferentProperties() => Publish();

    private static RuleDescription Action(string expression) => new("rule", new TrueFilter(), new RuleAction(expression));

    private void CreateTopic(int subscriptions, Func<int, RuleDescription> createRule)
    {
        var broker = new Azure.Broker.Broker(
            new BrokerClocks(TimeProvider.System, TimeProvider.System), new MessageRewriter(), new MessagePropertyReaderFactory(),
            new RuleCompiler());
        Require(broker.Namespace.CreateTopic(new TopicDescription("topic")).Error);
        for (var i = 0; i < subscriptions; i++)
        {
            Require(broker.Namespace.CreateSubscription(new SubscriptionDescription("topic", $"s{i}"), createRule(i)).Error);
            broker.TryGetEntity($"topic/Subscriptions/s{i}", out var subscription);
            var consumer = subscription!.AddConsumer(new DiscardingSink(), new ConsumerOptions(ReceiveMode.ReceiveAndDelete));
            Require(consumer.Error);
            consumer.Value!.UpdateCredit(uint.MaxValue, drain: false);
        }

        broker.TryGetEntity("topic", out var topic);
        _topic = topic!;
    }

    private long Publish()
    {
        var result = _topic.Enqueue(_message, default);
        Require(result.Error);
        return result.SequenceNumber;
    }

    private static void Require(BrokerError error)
    {
        if (!error.IsSuccess)
        {
            throw new InvalidOperationException(error.ToString());
        }
    }
}

using BenchmarkDotNet.Attributes;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Azure.Protocol;

namespace Route127.Bench.Micro.Broker;

/// <summary>
/// Sends one message of 1 KB to a topic. Every subscription has a receiver that takes it at once, so nothing piles up.
/// </summary>
public class TopicPublishBenchmarks
{
    private IMessageEntity _topic = null!;
    private EncodedMessage _message = null!;

    [Params(1, 100)]
    public int Subscriptions { get; set; }

    /// <summary>Whether each subscription has a SQL filter that matches, instead of the default rule.</summary>
    [Params(false, true)]
    public bool SqlFilter { get; set; }

    [GlobalSetup]
    public void CreateTopic()
    {
        var rewriter = new MessageRewriter();
        var broker = new Azure.Broker.Broker(
            new BrokerClocks(TimeProvider.System, TimeProvider.System), rewriter, new MessagePropertyReaderFactory(), new RuleCompiler());
        Require(broker.Namespace.CreateTopic(new TopicDescription("topic")).Error);
        var rule = SqlFilter ? new RuleDescription("color", new SqlFilter("color = 'red'")) : null;
        for (var i = 0; i < Subscriptions; i++)
        {
            Require(broker.Namespace.CreateSubscription(new SubscriptionDescription("topic", $"s{i}"), rule).Error);
            broker.TryGetEntity($"topic/Subscriptions/s{i}", out var subscription);
            var consumer = subscription!.AddConsumer(new DiscardingSink(), new ConsumerOptions(ReceiveMode.ReceiveAndDelete));
            Require(consumer.Error);
            consumer.Value!.UpdateCredit(uint.MaxValue, drain: false);
        }

        broker.TryGetEntity("topic", out var topic);
        _topic = topic!;

        // One data section with a binary value of 1,024 bytes.
        byte[] body = [0x00, 0x53, 0x75, 0xb0, 0x00, 0x00, 0x04, 0x00, .. new byte[1_024]];
        _message = rewriter.Apply(
            new EncodedMessage(body, new MessageSections { Body = new SectionRange(0, body.Length) }),
            [new PropertyChange("color", IsSystem: false, IsRemoval: false, PropertyValue.FromString("red"))]).Value!;
    }

    [Benchmark]
    public long Publish() => _topic.Enqueue(_message, default).SequenceNumber;

    private static void Require(BrokerError error)
    {
        if (!error.IsSuccess)
        {
            throw new InvalidOperationException(error.ToString());
        }
    }

    private sealed class DiscardingSink : IDeliverySink
    {
        public bool TryDeliver(in OutgoingDelivery delivery) => true;

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason)
        {
        }
    }
}

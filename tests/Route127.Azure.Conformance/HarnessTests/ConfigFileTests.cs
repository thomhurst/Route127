using System.Text.Json.Nodes;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

public sealed class ConfigFileTests
{
    [Test]
    public async Task A_queue_has_every_option_and_real_names_for_its_targets()
    {
        var topology = new Topology("chain")
        {
            Queues =
            [
                new("source")
                {
                    LockDuration = TimeSpan.FromSeconds(10),
                    ForwardTo = "target",
                    ForwardDeadLetteredMessagesTo = "topic",
                },
                new("target"),
            ],
            Topics = [new("topic")],
        };

        var (json, names) = Write(topology);

        await AssertJson(json["Queues"]![0], $$"""
            {"Name":"{{names["source"]}}","Properties":{
              "DefaultMessageTimeToLive":"P10675199DT2H48M5.4775807S","LockDuration":"PT10S","MaxDeliveryCount":10,
              "RequiresSession":false,"DeadLetteringOnMessageExpiration":false,
              "RequiresDuplicateDetection":false,"DuplicateDetectionHistoryTimeWindow":"PT1M",
              "ForwardTo":"{{names["target"]}}","ForwardDeadLetteredMessagesTo":"{{names["topic"]}}"} }
            """);
        await Assert.That(json["Queues"]![1]!["Properties"]!.AsObject().ContainsKey("ForwardTo")).IsFalse();
    }

    [Test]
    public async Task A_topic_has_its_subscriptions_and_rules()
    {
        var topology = new Topology("filtered")
        {
            Topics =
            [
                new("topic")
                {
                    DefaultMessageTimeToLive = TimeSpan.FromHours(1),
                    RequiresDuplicateDetection = true,
                    Subscriptions =
                    [
                        new("some")
                        {
                            RequiresSession = true,
                            ForwardTo = "queue",
                            Rules =
                            [
                                new("by-label", new CorrelationRuleFilter { Subject = "red", ApplicationProperties = { ["size"] = 10, ["big"] = true } }),
                                new("by-size", new SqlRuleFilter("size > 10"), new SqlRuleAction("SET big = TRUE")),
                                new("never", new FalseRuleFilter()),
                            ],
                        },
                        new("all"),
                    ],
                },
            ],
            Queues = [new("queue")],
        };

        var (json, names) = Write(topology);

        await AssertJson(json["Topics"]![0], $$"""
            {"Name":"{{names["topic"]}}",
             "Properties":{"DefaultMessageTimeToLive":"PT1H","RequiresDuplicateDetection":true,"DuplicateDetectionHistoryTimeWindow":"PT1M"},
             "Subscriptions":[
              {"Name":"some","Properties":{
                "DefaultMessageTimeToLive":"P10675199DT2H48M5.4775807S","LockDuration":"PT1M","MaxDeliveryCount":10,
                "RequiresSession":true,"DeadLetteringOnMessageExpiration":false,"ForwardTo":"{{names["queue"]}}"},
               "Rules":[
                {"Name":"by-label","Properties":{"FilterType":"Correlation","CorrelationFilter":{"Label":"red","Properties":{"size":10,"big":true} } } },
                {"Name":"by-size","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"size > 10"},"Action":{"SqlExpression":"SET big = TRUE"} } },
                {"Name":"never","Properties":{"FilterType":"Sql","SqlFilter":{"SqlExpression":"1=0"} } }]},
              {"Name":"all","Properties":{
                "DefaultMessageTimeToLive":"P10675199DT2H48M5.4775807S","LockDuration":"PT1M","MaxDeliveryCount":10,
                "RequiresSession":false,"DeadLetteringOnMessageExpiration":false},
               "Rules":[]}]}
            """);
    }

    [Test]
    public async Task Defaults_are_those_of_the_administration_client()
    {
        var queue = new QueueDefinition("q");
        var topic = new TopicDefinition("t");
        var subscription = new SubscriptionDefinition("s");
        var sdkQueue = new CreateQueueOptions("q");
        var sdkTopic = new CreateTopicOptions("t");
        var sdkSubscription = new CreateSubscriptionOptions("t", "s");

        await Assert.That((queue.DefaultMessageTimeToLive, queue.LockDuration, queue.MaxDeliveryCount, queue.DuplicateDetectionHistoryTimeWindow))
            .IsEqualTo((sdkQueue.DefaultMessageTimeToLive, sdkQueue.LockDuration, sdkQueue.MaxDeliveryCount, sdkQueue.DuplicateDetectionHistoryTimeWindow));
        await Assert.That((topic.DefaultMessageTimeToLive, topic.DuplicateDetectionHistoryTimeWindow))
            .IsEqualTo((sdkTopic.DefaultMessageTimeToLive, sdkTopic.DuplicateDetectionHistoryTimeWindow));
        await Assert.That((subscription.DefaultMessageTimeToLive, subscription.LockDuration, subscription.MaxDeliveryCount))
            .IsEqualTo((sdkSubscription.DefaultMessageTimeToLive, sdkSubscription.LockDuration, sdkSubscription.MaxDeliveryCount));
    }

    [Test]
    [MethodDataSource(nameof(InexpressibleTopologies))]
    public async Task An_option_that_the_file_cannot_express_is_refused(string option, Topology topology) =>
        await Assert.That(() => Write(topology))
            .Throws<NotSupportedException>()
            .WithMessageContaining(option);

    public static IEnumerable<Func<(string Option, Topology Topology)>> InexpressibleTopologies()
    {
        yield return () => ("AutoDeleteOnIdle of 'q'", WithQueue(new("q") { AutoDeleteOnIdle = TimeSpan.FromMinutes(5) }));
        yield return () => ("Status of 'q'", WithQueue(new("q") { Status = EntityStatus.Disabled }));
        yield return () => ("UserMetadata of 'q'", WithQueue(new("q") { UserMetadata = "text" }));
        yield return () => ("MaxSizeInMegabytes of 'q'", WithQueue(new("q") { MaxSizeInMegabytes = 2048 }));
        yield return () => ("AuthorizationRules of 'q'", WithQueue(new("q") { AuthorizationRules = [] }));
        yield return () => ("MaxSizeInMegabytes of 't'", new("t") { Topics = [new("t") { MaxSizeInMegabytes = 2048 }] });
        yield return () => ("AuthorizationRules of 't'", new("t") { Topics = [new("t") { AuthorizationRules = [] }] });
        yield return () => ("DeadLetteringOnFilterEvaluationExceptions of 's'", WithSubscription(new("s") { DeadLetteringOnFilterEvaluationExceptions = false }));
        yield return () => ("filter of rule 'r'", WithRule(new("r", new SqlRuleFilter("size > @size") { Parameters = { ["@size"] = 10 } })));
        yield return () => ("action of rule 'r'", WithRule(new("r", new TrueRuleFilter(), new SqlRuleAction("SET size = @size") { Parameters = { ["@size"] = 10 } })));
        yield return () => ("empty correlation filter of rule 'r'", WithRule(new("r", new CorrelationRuleFilter())));
        yield return () => ("Guid value of 'id'", WithRule(new("r", new CorrelationRuleFilter { ApplicationProperties = { ["id"] = Guid.Empty } })));
    }

    [Test]
    public async Task A_forwarding_target_outside_the_topology_is_refused() =>
        await Assert.That(() => Write(WithQueue(new("q") { ForwardTo = "elsewhere" })))
            .Throws<ArgumentException>()
            .WithMessageContaining("ForwardTo of 'q' names 'elsewhere'");

    private static Topology WithQueue(QueueDefinition queue) => new("t") { Queues = [queue] };

    private static Topology WithSubscription(SubscriptionDefinition subscription) =>
        new("t") { Topics = [new("t") { Subscriptions = [subscription] }] };

    private static Topology WithRule(RuleDefinition rule) => WithSubscription(new("s") { Rules = [rule] });

    /// <summary>Returns the namespace object of the file.</summary>
    private static (JsonNode Namespace, IReadOnlyDictionary<string, string> Names) Write(Topology topology)
    {
        var names = EntityNames.Assign(topology);
        var file = new ConfigFile();
        file.Add(topology, names);
        return (JsonNode.Parse(file.ToJson())!["UserConfig"]!["Namespaces"]![0]!, names);
    }

    private static async Task AssertJson(JsonNode? actual, string expected) =>
        await Assert.That(JsonNode.DeepEquals(actual, JsonNode.Parse(expected)))
            .IsTrue()
            .Because($"the file has {actual}");
}

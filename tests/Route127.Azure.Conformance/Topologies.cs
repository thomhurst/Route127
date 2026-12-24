using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance;

/// <summary>
/// The groups of entities that several tests ask for. Each call to <see cref="Route127Session.CreateAsync"/> creates new ones.
/// See tests/README.md before adding one.
/// </summary>
public static class Topologies
{
    /// <summary>One queue with the default options.</summary>
    public static Topology Queue { get; } = new()
    {
        Queues = [new("queue")],
    };

    /// <summary>
    /// A queue that accepts messages of 100 MB and one for small messages, for a <see cref="PremiumSession"/>. Five minutes is the
    /// longest lock, so that none ends while a client receives a large message.
    /// </summary>
    public static Topology LargeMessageQueues { get; } = new()
    {
        Queues =
        [
            new("large") { MaxMessageSizeInKilobytes = 102_400, LockDuration = TimeSpan.FromMinutes(5) },
            new("small") { LockDuration = TimeSpan.FromMinutes(5) },
        ],
    };

    /// <summary>A queue that forwards large messages to a topic, whose subscription forwards to a queue.</summary>
    public static Topology LargeMessageForwarding { get; } = new()
    {
        Queues =
        [
            new("source") { MaxMessageSizeInKilobytes = 102_400, ForwardTo = "topic" },
            new("target") { MaxMessageSizeInKilobytes = 102_400, LockDuration = TimeSpan.FromMinutes(5) },
        ],
        Topics = [new("topic") { MaxMessageSizeInKilobytes = 102_400, Subscriptions = [new("sub") { ForwardTo = "target" }] }],
    };

    /// <summary>One queue for a test that must wait for a lock to expire.</summary>
    public static Topology ShortLockQueue { get; } = new()
    {
        Queues = [new("queue") { LockDuration = TimeSpan.FromSeconds(10) }],
    };

    /// <summary>One queue for a test that must see a lock expire and whose messages are settled at once.</summary>
    public static Topology MinimalLockQueue { get; } = new()
    {
        Queues = [new("queue") { LockDuration = TimeSpan.FromSeconds(5) }],
    };

    /// <summary>One queue that requires sessions.</summary>
    public static Topology SessionQueue { get; } = new()
    {
        Queues = [new("queue") { RequiresSession = true }],
    };

    /// <summary>One queue that detects duplicates.</summary>
    public static Topology DuplicateDetectionQueue { get; } = new()
    {
        Queues = [new("queue") { RequiresDuplicateDetection = true }],
    };

    /// <summary>One topic that detects duplicates, with two subscriptions that get every message.</summary>
    public static Topology DuplicateDetectionTopic { get; } = new()
    {
        Topics = [new("topic") { RequiresDuplicateDetection = true, Subscriptions = [new("first"), new("second")] }],
    };

    /// <summary>One topic with two subscriptions that get every message.</summary>
    public static Topology Topic { get; } = new()
    {
        Topics = [new("topic") { Subscriptions = [new("first"), new("second")] }],
    };

    /// <summary>One topic with a subscription for a test that must see a lock expire.</summary>
    public static Topology MinimalLockTopic { get; } = new()
    {
        Topics = [new("topic") { Subscriptions = [new("sub") { LockDuration = TimeSpan.FromSeconds(5) }] }],
    };

    /// <summary>One topic with a subscription that has the default rule, for a test that changes the rules.</summary>
    public static Topology RuleTopic { get; } = new()
    {
        Topics = [new("topic") { Subscriptions = [new("sub")] }],
    };

    /// <summary>One topic with a subscription for each kind of result that rules can have.</summary>
    public static Topology TopicWithRules { get; } = new()
    {
        Topics =
        [
            new("topic")
            {
                Subscriptions =
                [
                    new("all"),
                    new("none") { Rules = [new("BooleanFilter", new FalseRuleFilter())] },
                    new("red") { Rules = [new("color", new SqlRuleFilter("color = 'red'"))] },
                    new("five-rules")
                    {
                        Rules =
                        [
                            new("a", new TrueRuleFilter(), new SqlRuleAction("SET color = 'blue'")),
                            new("b", new TrueRuleFilter()),
                            new("c", new TrueRuleFilter()),
                            new("d", new TrueRuleFilter()),
                            new("e", new TrueRuleFilter(), new SqlRuleAction("SET size = 'large'")),
                        ],
                    },
                    new("failing") { Rules = [new("broken", new SqlRuleFilter("sys.DoesNotExist = 'x'"))] },
                ],
            },
        ],
    };

    /// <summary>One topic with two subscriptions that get messages by the value of the property <c>color</c>.</summary>
    public static Topology FilteredTopic { get; } = new()
    {
        Topics =
        [
            new("topic")
            {
                Subscriptions =
                [
                    new("red") { Rules = [new("color", new SqlRuleFilter("color = 'red'"))] },
                    new("blue") { Rules = [new("color", new CorrelationRuleFilter { ApplicationProperties = { ["color"] = "blue" } })] },
                ],
            },
        ],
    };

    /// <summary>One topic with two subscriptions that require sessions.</summary>
    public static Topology SessionTopic { get; } = new()
    {
        Topics = [new("topic") { Subscriptions = [new("first") { RequiresSession = true }, new("second") { RequiresSession = true }] }],
    };

    /// <summary>One queue that requires sessions, for a test that must see the lock of a session expire.</summary>
    public static Topology MinimalLockSessionQueue { get; } = new()
    {
        Queues = [new("queue") { RequiresSession = true, LockDuration = TimeSpan.FromSeconds(5) }],
    };

    /// <summary>One queue that requires sessions, for a test in which no lock may end. Five minutes is the longest lock.</summary>
    public static Topology LongLockSessionQueue { get; } = new()
    {
        Queues = [new("queue") { RequiresSession = true, LockDuration = TimeSpan.FromMinutes(5) }],
    };

    /// <summary>One queue that requires sessions, for a test that must see a processor renew the lock of a session, or lose it.</summary>
    public static Topology ShortLockSessionQueue { get; } = new()
    {
        Queues = [new("queue") { RequiresSession = true, LockDuration = TimeSpan.FromSeconds(10) }],
    };

    /// <summary>One topic with a subscription that requires sessions, for a test that must see the lock of a session expire.</summary>
    public static Topology ShortLockSessionTopic { get; } = new()
    {
        Topics = [new("topic") { Subscriptions = [new("sub") { RequiresSession = true, LockDuration = TimeSpan.FromSeconds(10) }] }],
    };

    /// <summary>One queue for a test that must see a message lock outlive a connection.</summary>
    public static Topology HalfMinuteLockQueue { get; } = new()
    {
        Queues = [new("queue") { LockDuration = TimeSpan.FromSeconds(30) }],
    };

    /// <summary>A queue that forwards to another one, whose dead letters are forwarded to a third.</summary>
    public static Topology ForwardingQueues { get; } = new()
    {
        Queues =
        [
            new("source") { ForwardTo = "target" },
            new("target") { ForwardDeadLetteredMessagesTo = "dead-letters" },
            new("dead-letters"),
        ],
    };

    /// <summary>A subscription that forwards to a queue that requires sessions.</summary>
    public static Topology ForwardingToSessions { get; } = new()
    {
        Queues = [new("queue") { RequiresSession = true }],
        Topics = [new("topic") { Subscriptions = [new("sub") { ForwardTo = "queue" }] }],
    };

    /// <summary>A queue that forwards to a topic, which has a subscription that wants every message and one that wants none.</summary>
    public static Topology ForwardingToTopic { get; } = new()
    {
        Queues = [new("source") { ForwardTo = "topic" }],
        Topics =
        [
            new("topic") { Subscriptions = [new("all"), new("none") { Rules = [new("BooleanFilter", new FalseRuleFilter())] }] },
        ],
    };

    /// <summary>Six queues, each of which forwards to the next. A message can only reach the fifth.</summary>
    public static Topology ForwardingChain { get; } = new()
    {
        Queues =
        [
            new("a") { ForwardTo = "b" },
            new("b") { ForwardTo = "c" },
            new("c") { ForwardTo = "d" },
            new("d") { ForwardTo = "e" },
            new("e") { ForwardTo = "f" },
            new("f"),
        ],
    };

    /// <summary>Two queues that do not forward yet.</summary>
    public static Topology TwoQueues { get; } = new()
    {
        Queues = [new("source"), new("target")],
    };
}

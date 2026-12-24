using Microsoft.Extensions.Logging;
using Route127.Azure.Broker;

namespace Route127.Azure;

/// <summary>The settings of a <see cref="Route127Server"/>. They are read once, when it starts.</summary>
public sealed class Route127Options
{
    private readonly List<QueueDescription> _queues = [];
    private readonly List<TopicOptions> _topics = [];

    internal Route127Options()
    {
    }

    /// <summary>
    /// The clock for everything that happens to messages and entities: locks, time-to-live, scheduled messages, duplicate detection,
    /// the automatic deletion of idle entities and timestamps. A test can pass a clock that it controls. Start it at the current
    /// time, because clients compare these times with the system clock. Connections always use the system clock.
    /// </summary>
    public TimeProvider TimeProvider { get; set; } = TimeProvider.System;

    /// <summary>The port for AMQP. 0, the default, lets the operating system choose a free port.</summary>
    public int AmqpPort { get; set; }

    /// <summary>The port for the management API and <c>/health</c>. 0, the default, lets the operating system choose a free port.</summary>
    public int HttpPort { get; set; }

    /// <summary>
    /// The path of a <c>Config.json</c> for Microsoft's emulator, whose entities the server creates. The default is none.
    /// Entities that are added in code are created after them.
    /// </summary>
    public string? ConfigPath { get; set; }

    /// <summary>The text of a <c>Config.json</c>, instead of <see cref="ConfigPath"/>.</summary>
    public string? ConfigJson { get; set; }

    /// <summary>
    /// The tier of Azure Service Bus that the server reports. The default is <see cref="Route127Tier.Standard"/>. With
    /// <see cref="Route127Tier.Premium"/>, an entity can accept messages of up to 100 MB, and accepts 1 MB unless it sets
    /// <see cref="QueueOptions.MaxMessageSizeInKilobytes"/>. Such messages need a large enough <see cref="MemoryBudgetInBytes"/>.
    /// </summary>
    public Route127Tier Tier { get; set; }

    /// <summary>
    /// The memory in bytes that messages and other data of clients may use. At the limit, the server refuses to store more. Null, the
    /// default, means 40% of the memory that is available to the process.
    /// </summary>
    public long? MemoryBudgetInBytes { get; set; }

    /// <summary>Receives the log of the server, which does not dispose it. Null, the default, means no logging.</summary>
    public ILoggerFactory? LoggerFactory { get; set; }

    /// <summary>Adds a queue. Settings that are left out have the defaults of Azure Service Bus.</summary>
    /// <param name="name">The name of the queue.</param>
    /// <param name="configure">Changes the settings.</param>
    /// <returns>These options.</returns>
    public Route127Options AddQueue(string name, Action<QueueOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(name);
        var queue = new QueueOptions();
        configure?.Invoke(queue);
        _queues.Add(queue.ToDescription(name));

        return this;
    }

    /// <summary>Adds a topic. Settings that are left out have the defaults of Azure Service Bus.</summary>
    /// <param name="name">The name of the topic.</param>
    /// <param name="configure">Changes the settings and adds subscriptions.</param>
    /// <returns>These options.</returns>
    public Route127Options AddTopic(string name, Action<TopicOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(name);
        var topic = new TopicOptions(name);
        configure?.Invoke(topic);
        _topics.Add(topic);

        return this;
    }

    internal EmulatorServerOptions ToServerOptions()
    {
        ArgumentNullException.ThrowIfNull(TimeProvider);
        ThrowIfNoPort(AmqpPort, nameof(AmqpPort));
        ThrowIfNoPort(HttpPort, nameof(HttpPort));
        if (MemoryBudgetInBytes is { } budget)
        {
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(budget, nameof(MemoryBudgetInBytes));
        }

        var tier = Tier switch
        {
            Route127Tier.Standard => NamespaceTier.Standard,
            Route127Tier.Premium => NamespaceTier.Premium,
            _ => throw new ArgumentOutOfRangeException(nameof(Tier), Tier, "The tier is not known."),
        };

        return new EmulatorServerOptions
        {
            AmqpPort = AmqpPort,
            HttpPort = HttpPort,
            BrokerTime = TimeProvider,
            ConfigPath = ConfigPath,
            ConfigJson = ConfigJson,
            Tier = tier,
            MemoryBudgetInBytes = MemoryBudgetInBytes,
            LoggerFactory = LoggerFactory,
            Entities = new CodeEntities(
                [.. _topics.Select(topic => topic.ToDescription())], _queues, [.. _topics.SelectMany(topic => topic.Subscriptions)]),
        };
    }

    private static void ThrowIfNoPort(int port, string name)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(port, name);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(port, ushort.MaxValue, name);
    }
}

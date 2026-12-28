using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Logging;

namespace Route127.Azure.Broker;

/// <summary>One namespace in memory. Several can exist in one process and share nothing.</summary>
public sealed class Broker : IBroker
{
    private readonly EntityRegistry _registry = new();
    private readonly NamespaceManager _namespace;
    private readonly TransactionManager _transactions;

    /// <summary>Creates a broker without entities.</summary>
    /// <param name="clocks">The clocks.</param>
    /// <param name="rewriter">Changes the properties of messages, for example to add the reason for dead-lettering.</param>
    /// <param name="readers">Creates the readers with which rules look at a message.</param>
    /// <param name="ruleCompiler">Compiles the rules of subscriptions.</param>
    /// <param name="maxMessageSizeInKilobytes">
    /// The size limit of one message for entities whose description does not set one, from 1 to the highest of the tier. Null means the
    /// default of the tier.
    /// </param>
    /// <param name="memoryBudgetInBytes">The memory that the entities may hold for clients. The default is no limit.</param>
    /// <param name="expiryObserver">Learns how many messages expire, or null.</param>
    /// <param name="logger">Gets the events of the entities. Its exceptions are dropped. Null logs nothing.</param>
    /// <param name="tier">The tier, which limits the size of messages.</param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The size limit is not one that a description could have, or the memory budget is not positive.
    /// </exception>
    public Broker(
        BrokerClocks clocks, IMessageRewriter rewriter, IMessagePropertyReaderFactory readers, IRuleCompiler ruleCompiler,
        long? maxMessageSizeInKilobytes = null, long memoryBudgetInBytes = long.MaxValue,
        IExpiryObserver? expiryObserver = null, ILogger? logger = null, NamespaceTier tier = NamespaceTier.Standard)
        : this(
            clocks, rewriter, readers, ruleCompiler, maxMessageSizeInKilobytes, memoryBudgetInBytes, expiryObserver, logger, queue: null,
            tier: tier)
    {
    }

    /// <summary>Creates a broker whose forwarders run when a test wants them to, and that can have another margin for forwarding.</summary>
    internal Broker(
        BrokerClocks clocks, IMessageRewriter rewriter, IMessagePropertyReaderFactory readers, IRuleCompiler ruleCompiler,
        long? maxMessageSizeInKilobytes, long memoryBudgetInBytes, IExpiryObserver? expiryObserver, ILogger? logger,
        Action<IThreadPoolWorkItem>? queue, int forwardingPercentage = MemoryBudget.ForwardingPercentage,
        NamespaceTier tier = NamespaceTier.Standard)
    {
        ArgumentNullException.ThrowIfNull(clocks);
        ArgumentNullException.ThrowIfNull(rewriter);
        ArgumentNullException.ThrowIfNull(readers);
        ArgumentNullException.ThrowIfNull(ruleCompiler);
        var messageSize = maxMessageSizeInKilobytes ?? tier.GetDefaultMessageSizeInKilobytes();
        ArgumentOutOfRangeException.ThrowIfLessThan(messageSize, 1, nameof(maxMessageSizeInKilobytes));
        ArgumentOutOfRangeException.ThrowIfGreaterThan(messageSize, tier.GetMaxMessageSizeInKilobytes(), nameof(maxMessageSizeInKilobytes));

        logger = logger is null ? NullLogger.Instance : new SafeLogger(logger);
        Memory = new MemoryBudget(memoryBudgetInBytes, MemoryBudget.ResumePercentage, forwardingPercentage)
        {
            Logger = logger, ConnectionClock = clocks.Connection,
        };
        var forwarding = new Forwarding(_registry, readers, rewriter, clocks, Memory, logger, queue);
        _transactions = new TransactionManager(clocks.Broker, forwarding.TimerRetries);
        _namespace = new NamespaceManager(
            _registry, clocks, rewriter, readers, ruleCompiler, forwarding, tier, messageSize, Memory, expiryObserver, logger);
    }

    /// <inheritdoc/>
    public INamespaceManager Namespace => _namespace;

    /// <summary>The memory that the entities hold for clients.</summary>
    public MemoryBudget Memory { get; }

    /// <inheritdoc/>
    public ITransactionManager Transactions => _transactions;

    /// <summary>
    /// Counts the messages of every queue, topic and subscription, for metrics. Takes no namespace or entity lock, so the counts
    /// of one entity can be a little apart while messages move.
    /// </summary>
    public IEnumerable<EntityMessageCounts> GetMessageCounts()
    {
        foreach (var entity in _registry.Entities)
        {
            if (entity is MessageEntity queue)
            {
                yield return queue.GetMessageCounts();
            }
            else if (entity is TopicEntity topic)
            {
                yield return topic.GetMessageCounts();
                foreach (var subscription in topic.Subscriptions)
                {
                    yield return subscription.Entity.GetMessageCounts();
                }
            }
        }
    }

    /// <inheritdoc/>
    public bool TryGetEntity(string path, [NotNullWhen(true)] out IMessageEntity? entity)
    {
        ArgumentNullException.ThrowIfNull(path);

        return _registry.TryGetEntity(path, out entity);
    }

    /// <summary>
    /// Rolls back every transaction, deletes every entity and refuses new ones. Afterwards no timer of the broker is set, so its clock
    /// no longer keeps it in memory. Called on any thread, without any broker lock, after the connections have ended. It can be called
    /// twice.
    /// </summary>
    public void Close()
    {
        _transactions.Close();
        _namespace.Close();
    }
}

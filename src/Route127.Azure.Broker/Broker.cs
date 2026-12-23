using System.Diagnostics.CodeAnalysis;

namespace Route127.Azure.Broker;

/// <summary>One namespace in memory. Several can exist in one process and share nothing.</summary>
public sealed class Broker : IBroker
{
    private readonly EntityRegistry _registry = new();

    /// <summary>Creates a broker without entities.</summary>
    /// <param name="clocks">The clocks.</param>
    /// <param name="rewriter">Changes the properties of messages, for example to add the reason for dead-lettering.</param>
    /// <param name="readers">Creates the readers with which rules look at a message.</param>
    /// <param name="ruleCompiler">Compiles the rules of subscriptions.</param>
    /// <param name="maxMessageSizeInKilobytes">
    /// The size limit of one message for entities whose description does not set one, from 1 to 1024.
    /// </param>
    /// <param name="memoryBudgetInBytes">The memory that the entities may hold for clients. The default is no limit.</param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// The size limit is not one that a description could have, or the memory budget is not positive.
    /// </exception>
    public Broker(
        BrokerClocks clocks, IMessageRewriter rewriter, IMessagePropertyReaderFactory readers, IRuleCompiler ruleCompiler,
        long maxMessageSizeInKilobytes = 256, long memoryBudgetInBytes = long.MaxValue)
    {
        ArgumentNullException.ThrowIfNull(clocks);
        ArgumentNullException.ThrowIfNull(rewriter);
        ArgumentNullException.ThrowIfNull(readers);
        ArgumentNullException.ThrowIfNull(ruleCompiler);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxMessageSizeInKilobytes, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxMessageSizeInKilobytes, EntityValidation.MaxMessageSizeInKilobytes);

        Memory = new MemoryBudget(memoryBudgetInBytes);
        Namespace = new NamespaceManager(_registry, clocks, rewriter, readers, ruleCompiler, maxMessageSizeInKilobytes, Memory);
    }

    /// <inheritdoc/>
    public INamespaceManager Namespace { get; }

    /// <summary>The memory that the entities hold for clients.</summary>
    public MemoryBudget Memory { get; }

    /// <inheritdoc/>
    public ITransactionManager Transactions { get; } = new UnsupportedTransactions();

    /// <inheritdoc/>
    public bool TryGetEntity(string path, [NotNullWhen(true)] out IMessageEntity? entity)
    {
        ArgumentNullException.ThrowIfNull(path);

        return _registry.TryGetEntity(path, out entity);
    }
}

using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol.Errors;

namespace Route127.Azure.Protocol;

/// <summary>Lets the AMQP engine use the memory budget of a broker.</summary>
/// <param name="budget">The budget of the broker.</param>
/// <param name="connectionClock">The clock for the times in errors. Never the broker clock.</param>
public sealed class EngineMemory(MemoryBudget budget, TimeProvider connectionClock) : IMemoryBudget
{
    /// <inheritdoc/>
    public long LimitInBytes => budget.LimitInBytes;

    /// <inheritdoc/>
    public bool TryReserve(long bytes) => budget.TryReserve(bytes);

    /// <inheritdoc/>
    public bool TryReserveMore(long bytes) => budget.TryReserveMore(bytes);

    /// <inheritdoc/>
    public void Add(long bytes) => budget.Add(bytes);

    /// <inheritdoc/>
    public void Release(long bytes) => budget.Release(bytes);

    /// <inheritdoc/>
    public AmqpErrorInfo Refuse(MemoryLimit limit)
    {
        BrokerError error;
        if (limit == MemoryLimit.Budget)
        {
            error = budget.Refusal;
            budget.RecordRefusal(error.Code);
        }
        else if (limit == MemoryLimit.WholeBudget)
        {
            // Not recorded either, because the budget is not used.
            error = budget.NeverFits;
        }
        else
        {
            // Not recorded in the budget, because that could refuse the messages of other connections.
            error = new BrokerError(BrokerErrorCode.ServerBusy, "The connection has too many messages that are not complete.");
        }

        return ErrorMapper.Map(error, default, connectionClock.GetUtcNow()).Error;
    }
}

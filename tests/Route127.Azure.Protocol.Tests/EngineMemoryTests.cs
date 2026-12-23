using Microsoft.Extensions.Time.Testing;
using Route127.Amqp.Server;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Tests;

public class EngineMemoryTests
{
    private readonly MemoryBudget _budget = new(1000);
    private readonly EngineMemory _memory;

    public EngineMemoryTests() => _memory = new EngineMemory(_budget, new FakeTimeProvider());

    [Test]
    public async Task Uses_the_budget_of_the_broker()
    {
        await Assert.That(_memory.LimitInBytes).IsEqualTo(1000);
        await Assert.That(_memory.TryReserve(900)).IsTrue();
        await Assert.That(_memory.TryReserve(101)).IsFalse();
        _memory.Add(200);
        await Assert.That(_budget.UsedInBytes).IsEqualTo(1100);

        _memory.Release(1100);
        await Assert.That(_budget.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task A_refusal_because_of_the_budget_counts_there()
    {
        _memory.Add(950);

        var error = _memory.Refuse(MemoryLimit.Budget);

        await Assert.That(error.Condition).IsEqualTo("com.microsoft:server-busy");
        await Assert.That(error.Description).Contains("memory budget of 1000 bytes");
        await Assert.That(_budget.RefusalCount).IsEqualTo(1);
        await Assert.That(_memory.TryReserve(1)).IsFalse();
    }

    [Test]
    public async Task A_refusal_because_of_one_connection_does_not_affect_the_others()
    {
        _memory.Add(950);

        var error = _memory.Refuse(MemoryLimit.Connection);

        await Assert.That(error.Condition).IsEqualTo("com.microsoft:server-busy");
        await Assert.That(error.Description).Contains("The connection has too many messages that are not complete. TrackingId:");
        await Assert.That(_budget.RefusalCount).IsEqualTo(0);
        await Assert.That(_memory.TryReserve(1)).IsTrue();
    }

    [Test]
    public async Task A_message_that_is_larger_than_the_budget_is_not_a_refusal_of_the_budget()
    {
        _memory.Add(950);

        var error = _memory.Refuse(MemoryLimit.WholeBudget);

        await Assert.That(error.Condition).IsEqualTo("amqp:link:message-size-exceeded");
        await Assert.That(error.Description).Contains("the whole memory budget of 1000 bytes");
        await Assert.That(error.Description).Contains("ROUTE127_MEMORY_BUDGET_MB");
        await Assert.That(_budget.RefusalCount).IsEqualTo(0);
        await Assert.That(_memory.TryReserve(1)).IsTrue();
        await Assert.That(_memory.TryReserveMore(50)).IsFalse();
        await Assert.That(_memory.TryReserveMore(49)).IsTrue();
    }
}

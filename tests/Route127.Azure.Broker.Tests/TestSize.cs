namespace Route127.Azure.Broker.Tests;

internal static class TestSize
{
    /// <summary>Creates the size of an entity whose broker has no memory limit.</summary>
    public static EntitySize Create() => new(new MemoryBudget(long.MaxValue));
}

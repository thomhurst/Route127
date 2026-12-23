using System.Reflection;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance;

/// <summary>
/// Every group of entities that a test can ask for. The broker starts with <see cref="Topology.Copies"/> copies of each,
/// and each call to <see cref="Route127Session.CreateAsync"/> uses one. See tests/README.md before adding one.
/// </summary>
public static class Topologies
{
    /// <summary>One queue with the default options. Most tests use it, so it has more copies.</summary>
    public static Topology Queue { get; } = new()
    {
        Copies = 100,
        Queues = [new("queue")],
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

    internal static IReadOnlyList<Topology> All { get; } =
    [
        .. typeof(Topologies)
            .GetProperties(BindingFlags.Public | BindingFlags.Static)
            .Where(property => property.PropertyType == typeof(Topology))
            .Select(property => (Topology)property.GetValue(null)!),
    ];
}

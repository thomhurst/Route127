namespace Route127.Azure.Conformance.Harness;

/// <summary>The entities that one test owns. No other test sees them.</summary>
public sealed class EntityScope : IAsyncDisposable
{
    private readonly Topology _topology;
    private readonly IReadOnlyDictionary<string, string> _names;

    internal EntityScope(Topology topology, IReadOnlyDictionary<string, string> names)
    {
        _topology = topology;
        _names = names;
    }

    /// <summary>
    /// The name in the broker of a queue or topic of the topology. Subscriptions and rules keep the name they have in the
    /// topology, so use that directly.
    /// </summary>
    public string this[string localName] => _names.TryGetValue(localName, out var name)
        ? name
        : throw new KeyNotFoundException(
            $"Topology '{_topology.Name}' has no queue or topic named '{localName}'. It has: {string.Join(", ", _names.Keys)}.");

    /// <summary>Does nothing yet, because the pool never reuses a copy. #36 deletes the entities here.</summary>
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

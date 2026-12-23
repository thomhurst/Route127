namespace Route127.Azure.Conformance.Harness;

/// <summary>The entities that one test owns. No other test uses them.</summary>
public sealed class EntityScope : IAsyncDisposable
{
    private readonly Topology _topology;
    private readonly IReadOnlyDictionary<string, string> _names;
    private readonly Func<Task> _delete;

    internal EntityScope(Topology topology, IReadOnlyDictionary<string, string> names, Func<Task> delete)
    {
        _topology = topology;
        _names = names;
        _delete = delete;
    }

    /// <summary>
    /// The name in the broker of a queue or topic of the topology. Subscriptions and rules keep the name they have in the
    /// topology, so use that directly.
    /// </summary>
    public string this[string localName] => _names.TryGetValue(localName, out var name)
        ? name
        : throw new KeyNotFoundException(
            $"Topology '{_topology.Name}' has no queue or topic named '{localName}'. It has: {string.Join(", ", _names.Keys)}.");

    /// <summary>Deletes the entities, in reverse order of their creation. One that the test has deleted is no error.</summary>
    public async ValueTask DisposeAsync() => await _delete();
}

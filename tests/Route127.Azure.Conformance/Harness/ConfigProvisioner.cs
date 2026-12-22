using System.Collections.Concurrent;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// Hands out copies of the topologies from a pool that the broker creates from <c>Config.json</c> when it starts. #36
/// replaces it with the management API.
/// </summary>
internal sealed class ConfigProvisioner : IEntityProvisioner
{
    private readonly Dictionary<Topology, ConcurrentQueue<EntityScope>> _pool = [];

    public ConfigProvisioner(IEnumerable<Topology> topologies)
    {
        var file = new ConfigFile();
        foreach (var topology in topologies)
        {
            var copies = new ConcurrentQueue<EntityScope>();
            for (var copy = 0; copy < topology.Copies; copy++)
            {
                var names = EntityNames.Assign(topology);
                file.Add(topology, names);
                copies.Enqueue(new EntityScope(topology, names));
            }

            _pool.Add(topology, copies);
        }

        ConfigJson = file.ToJson();
    }

    /// <summary>The file that the broker must start with.</summary>
    public string ConfigJson { get; }

    public Task<EntityScope> CreateAsync(Topology topology, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (!_pool.TryGetValue(topology, out var copies))
        {
            throw new InvalidOperationException(
                $"Topology '{topology.Name}' is not in the pool. Make it a public static property of {FileToEdit}.");
        }

        if (!copies.TryDequeue(out var scope))
        {
            throw new InvalidOperationException(
                $"Topology '{topology.Name}' has no unused copy left: this run used all {topology.Copies}. "
                + $"Set a higher {nameof(Topology.Copies)} for it in {FileToEdit}.");
        }

        return Task.FromResult(scope);
    }

    private const string FileToEdit = "tests/Route127.Azure.Conformance/Topologies.cs";
}

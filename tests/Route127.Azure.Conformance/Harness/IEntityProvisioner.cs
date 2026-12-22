namespace Route127.Azure.Conformance.Harness;

/// <summary>Supplies the entities for one test.</summary>
internal interface IEntityProvisioner
{
    Task<EntityScope> CreateAsync(Topology topology, CancellationToken cancellationToken);
}

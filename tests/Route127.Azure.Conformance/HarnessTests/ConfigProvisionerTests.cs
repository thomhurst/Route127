using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

public sealed class ConfigProvisionerTests
{
    private static readonly Topology Small = new("small") { Copies = 2, Queues = [new("queue")] };

    [Test]
    public async Task Two_requests_get_different_copies_that_are_both_in_the_file(CancellationToken ct)
    {
        var provisioner = new ConfigProvisioner([Small]);

        await using var first = await provisioner.CreateAsync(Small, ct);
        await using var second = await provisioner.CreateAsync(Small, ct);

        await Assert.That(first["queue"]).IsNotEqualTo(second["queue"]);
        await Assert.That(provisioner.ConfigJson).Contains(first["queue"]);
        await Assert.That(provisioner.ConfigJson).Contains(second["queue"]);
    }

    [Test]
    public async Task A_released_copy_is_not_reused_and_the_error_says_what_to_edit(CancellationToken ct)
    {
        var provisioner = new ConfigProvisioner([Small]);
        for (var copy = 0; copy < Small.Copies; copy++)
        {
            await using var scope = await provisioner.CreateAsync(Small, ct);
        }

        await Assert.That(async () => await provisioner.CreateAsync(Small, ct))
            .Throws<InvalidOperationException>()
            .WithMessage(
                "Topology 'small' has no unused copy left: this run used all 2. "
                + "Set a higher Copies for it in tests/Route127.Azure.Conformance/Topologies.cs.");
    }

    [Test]
    public async Task A_topology_outside_the_pool_is_refused(CancellationToken ct) =>
        await Assert.That(async () => await new ConfigProvisioner([]).CreateAsync(Small, ct))
            .Throws<InvalidOperationException>()
            .WithMessageContaining("Topologies.cs");

    [Test]
    public async Task The_scope_names_the_topology_when_a_local_name_is_wrong(CancellationToken ct)
    {
        await using var scope = await new ConfigProvisioner([Small]).CreateAsync(Small, ct);

        await Assert.That(() => scope["topic"])
            .Throws<KeyNotFoundException>()
            .WithMessage("Topology 'small' has no queue or topic named 'topic'. It has: queue.");
    }

    [Test]
    public async Task Every_member_of_Topologies_is_in_the_pool_under_its_own_name() =>
        await Assert.That(Topologies.All.Select(topology => topology.Name))
            .IsEquivalentTo(typeof(Topologies).GetProperties().Select(property => property.Name));
}

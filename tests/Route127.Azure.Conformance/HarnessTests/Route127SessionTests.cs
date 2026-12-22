using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

[ClassDataSource<Route127Session>(Shared = SharedType.PerTestSession)]
public sealed class Route127SessionTests(Route127Session broker)
{
    [Test]
    public async Task Each_test_gets_its_own_entities(CancellationToken ct)
    {
        await using var first = await broker.CreateAsync(Topologies.Queue, ct);
        await using var second = await broker.CreateAsync(Topologies.Queue, ct);

        await Assert.That(first["queue"]).IsNotEqualTo(second["queue"]);
    }

    [Test]
    public async Task Connection_strings_select_the_emulator_and_different_ports()
    {
        var messaging = ServiceBusConnectionStringProperties.Parse(broker.ConnectionString);
        var administration = ServiceBusConnectionStringProperties.Parse(broker.AdministrationConnectionString);

        await Assert.That(broker.ConnectionString).Contains("UseDevelopmentEmulator=true");
        await Assert.That(broker.AdministrationConnectionString).Contains("UseDevelopmentEmulator=true");
        await Assert.That(messaging.Endpoint.Port).IsNotEqualTo(administration.Endpoint.Port);
    }

    [Test]
    public async Task Clients_use_the_defaults_of_the_SDK_live_tests_unless_the_test_chooses_others()
    {
        await using var standard = broker.CreateClient();
        await using var custom = broker.CreateClient(new() { Identifier = "custom" });

        await Assert.That(standard.FullyQualifiedNamespace).IsEqualTo(ServiceBusConnectionStringProperties.Parse(broker.ConnectionString).FullyQualifiedNamespace);
        await Assert.That(custom.Identifier).IsEqualTo("custom");
        await Assert.That(broker.CreateAdministrationClient()).IsNotNull();
    }
}

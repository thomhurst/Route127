using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Testcontainers;

namespace Route127.Integrations.Testcontainers;

/// <summary>The package Route127.Azure.Testcontainers, which starts nothing but Route127.Azure.</summary>
public sealed class PackageTests
{
    private static readonly string ConfigPath = Path.Combine(AppContext.BaseDirectory, "Config.json");

    [Test]
    public async Task Starts_without_configuration(CancellationToken ct)
    {
        await using var container = new Route127ServiceBusBuilder(Checks.Image).Build();
        await Checks.StartAsync(container, ct);

        // The entities of Microsoft's default file.
        var administration = new ServiceBusAdministrationClient(container.GetAdministrationConnectionString());
        await Assert.That((await administration.QueueExistsAsync("queue.1", ct)).Value).IsTrue();
        await Checks.CreateAndDeleteQueueAsync(container.GetAdministrationConnectionString(), ct);

        await Checks.StopAsync(container, ct);
    }

    [Test]
    public async Task Starts_with_a_file(CancellationToken ct)
    {
        await using var container = new Route127ServiceBusBuilder(Checks.Image)
            .WithConfig(ConfigPath)
            .WithEnvironment("ROUTE127_LOG_LEVEL", "Debug")
            .Build();
        await Checks.StartAsync(container, ct);

        await Checks.SendAndCompleteAsync(container.GetConnectionString(), ct);
        await Checks.CreateAndDeleteQueueAsync(container.GetAdministrationConnectionString(), ct);

        await Checks.StopAsync(container, ct);
    }

    [Test]
    public async Task Two_containers_with_json_text_share_nothing(CancellationToken ct)
    {
        var json = await File.ReadAllTextAsync(ConfigPath, ct);
        await using var first = new Route127ServiceBusBuilder(Checks.Image).WithConfig(json).Build();
        await using var second = new Route127ServiceBusBuilder(Checks.Image).WithConfig(json).Build();
        await Task.WhenAll(first.StartAsync(ct), second.StartAsync(ct));

        await new ServiceBusAdministrationClient(first.GetAdministrationConnectionString()).CreateQueueAsync("only-first", ct);
        var other = new ServiceBusAdministrationClient(second.GetAdministrationConnectionString());
        await Assert.That((await other.QueueExistsAsync("only-first", ct)).Value).IsFalse();

        await Checks.SendAndCompleteAsync(first.GetConnectionString(), ct);
        await Checks.SendAndCompleteAsync(second.GetConnectionString(), ct);
    }

    [Test]
    public async Task Bad_configuration_gives_the_log_of_the_container(CancellationToken ct)
    {
        await using var container = new Route127ServiceBusBuilder(Checks.Image)
            .WithConfig("""{ "UserConfig": { "Namespaces": [] } }""")
            .Build();

        var exception = await Assert.That(async () => await container.StartAsync(ct)).Throws<Exception>();

        await Assert.That(exception!.ToString()).Contains("The number of namespaces is 0, but it must be 1.");
    }

    [Test]
    public async Task Refuses_a_missing_file() =>
        await Assert.That(() => new Route127ServiceBusBuilder(Checks.Image).WithConfig("missing.json")).Throws<FileNotFoundException>();
}

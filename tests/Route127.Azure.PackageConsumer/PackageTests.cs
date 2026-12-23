using System.Reflection;
using System.Xml.Linq;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Microsoft.Extensions.Time.Testing;

namespace Route127.Azure.PackageConsumer;

/// <summary>The examples of the package README, and what is in the package.</summary>
public class PackageTests
{
    private const int HangLimit = 60_000;

    private static readonly string PackageDirectory = typeof(PackageTests).Assembly
        .GetCustomAttributes<AssemblyMetadataAttribute>()
        .Single(attribute => attribute.Key == "PackageDirectory").Value!;

    [Test]
    [Timeout(HangLimit)]
    public async Task Sends_receives_and_administers(CancellationToken cancellationToken)
    {
        await using var bus = await Route127Azure.StartAsync(
            options =>
            {
                options.AddQueue("orders", queue => queue.MaxDeliveryCount = 3);
                options.AddTopic("events", topic => topic.AddSubscription("audit"));
            },
            cancellationToken);

        await using var client = new ServiceBusClient(bus.ConnectionString);
        await client.CreateSender("orders").SendMessageAsync(new ServiceBusMessage("hello"), cancellationToken);
        await client.CreateSender("events").SendMessageAsync(new ServiceBusMessage("hello"), cancellationToken);

        foreach (var receiver in new[] { client.CreateReceiver("orders"), client.CreateReceiver("events", "audit") })
        {
            var message = await receiver.ReceiveMessageAsync(cancellationToken: cancellationToken);
            await Assert.That(message.Body.ToString()).IsEqualTo("hello");
            await receiver.CompleteMessageAsync(message, cancellationToken);
        }

        var admin = new ServiceBusAdministrationClient(bus.AdministrationConnectionString);
        await admin.CreateQueueAsync("invoices", cancellationToken);
        await Assert.That((await admin.QueueExistsAsync("invoices", cancellationToken)).Value).IsTrue();
        await Assert.That((await admin.GetQueueAsync("orders", cancellationToken)).Value.MaxDeliveryCount).IsEqualTo(3);
    }

    [Test]
    [Timeout(HangLimit)]
    public async Task Lock_ends_when_the_clock_advances(CancellationToken cancellationToken)
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        await using var bus = await Route127Azure.StartAsync(
            options =>
            {
                options.TimeProvider = time;
                options.AddQueue("orders", queue => queue.LockDuration = TimeSpan.FromMinutes(1));
            },
            cancellationToken);

        await using var client = new ServiceBusClient(bus.ConnectionString);
        await client.CreateSender("orders").SendMessageAsync(new ServiceBusMessage("hello"), cancellationToken);
        var receiver = client.CreateReceiver("orders");
        await receiver.ReceiveMessageAsync(cancellationToken: cancellationToken);

        time.Advance(TimeSpan.FromMinutes(1));

        var again = await receiver.ReceiveMessageAsync(cancellationToken: cancellationToken);
        await Assert.That(again.DeliveryCount).IsEqualTo(2);
    }

    [Test]
    public async Task Compiler_sees_only_the_supported_assembly()
    {
        foreach (var framework in new[] { "net10.0", "net11.0" })
        {
            var references = Directory.GetFiles(Path.Combine(PackageDirectory, "ref", framework)).Select(Path.GetFileName).Order(StringComparer.Ordinal);

            await Assert.That(string.Join(' ', references)).IsEqualTo("Route127.Azure.dll Route127.Azure.xml");
        }
    }

    [Test]
    public async Task Every_assembly_has_its_symbols()
    {
        string[] assemblies =
        [
            "Route127.Amqp",
            "Route127.Amqp.Server",
            "Route127.Azure",
            "Route127.Azure.Admin",
            "Route127.Azure.Broker",
            "Route127.Azure.Filters",
            "Route127.Azure.Protocol",
        ];

        foreach (var framework in new[] { "net10.0", "net11.0" })
        {
            var files = Directory.GetFiles(Path.Combine(PackageDirectory, "lib", framework)).Select(Path.GetFileName).ToHashSet();
            foreach (var assembly in assemblies)
            {
                await Assert.That(files).Contains($"{assembly}.dll");
                await Assert.That(files).Contains($"{assembly}.pdb");
            }
        }
    }

    [Test]
    public async Task Package_depends_on_no_other_package()
    {
        var nuspec = XDocument.Load(Path.Combine(PackageDirectory, "route127.azure.nuspec"));

        await Assert.That(nuspec.Descendants().Count(element => element.Name.LocalName == "dependency")).IsEqualTo(0);
        await Assert.That(File.Exists(Path.Combine(PackageDirectory, "README.md"))).IsTrue();
    }
}

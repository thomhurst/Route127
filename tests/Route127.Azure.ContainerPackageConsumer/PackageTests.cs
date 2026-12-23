using System.Reflection;
using System.Xml.Linq;
using Aspire.Hosting;
using Aspire.Hosting.ApplicationModel;
using Route127.Azure.Testcontainers;

namespace Route127.Azure.ContainerPackageConsumer;

/// <summary>What is in the packages, and which image they start. tests/integrations starts it.</summary>
public class PackageTests
{
    private static readonly string ExpectedImage = $"ghcr.io/thomhurst/route127-azure:{Read("Version")}";

    [Test]
    public async Task Testcontainers_starts_the_image_with_the_version_of_the_package()
    {
        await using var container = new Route127ServiceBusBuilder().Build();

        await Assert.That(container.Image.FullName).IsEqualTo(ExpectedImage);
    }

    [Test]
    public async Task Aspire_starts_the_image_with_the_version_of_the_package()
    {
        var builder = DistributedApplication.CreateBuilder(new DistributedApplicationOptions { DisableDashboard = true });
        var messaging = builder.AddAzureServiceBus("messaging").RunAsRoute127();

        await Assert.That(messaging.Resource.TryGetContainerImageName(out var image)).IsTrue();
        await Assert.That(image).IsEqualTo(ExpectedImage);
    }

    [Test]
    [Arguments("Route127.Azure.Aspire.Hosting", "net10.0", "Aspire.Hosting.Azure.ServiceBus")]
    [Arguments("Route127.Azure.Testcontainers", "netstandard2.0", "Testcontainers")]
    public async Task Package_has_one_dependency_and_everything_that_users_need(string package, string framework, string dependency)
    {
        var directory = Read(package);
        var nuspec = XDocument.Load(Path.Combine(directory, $"{package.ToLowerInvariant()}.nuspec"));
        var elements = nuspec.Descendants().ToLookup(element => element.Name.LocalName);

        await Assert.That(string.Join(' ', elements["dependency"].Select(element => element.Attribute("id")!.Value))).IsEqualTo(dependency);
        await Assert.That(elements["license"].Single().Value).IsEqualTo("MIT");
        await Assert.That(elements["readme"].Single().Value).IsEqualTo("README.md");
        await Assert.That(File.Exists(Path.Combine(directory, "README.md"))).IsTrue();

        // Source link needs the commit.
        await Assert.That(elements["repository"].Single().Attribute("commit")!.Value).Length().IsEqualTo(40);
        foreach (var extension in new[] { "dll", "pdb", "xml" })
        {
            await Assert.That(File.Exists(Path.Combine(directory, "lib", framework, $"{package}.{extension}"))).IsTrue();
        }
    }

    [Test]
    public async Task Aspire_package_has_the_notice_of_the_code_that_it_adapts()
    {
        var notices = await File.ReadAllTextAsync(Path.Combine(Read("Route127.Azure.Aspire.Hosting"), "THIRD-PARTY-NOTICES.md"));

        await Assert.That(notices).Contains("(`microsoft/aspire`)");
        await Assert.That(notices).Contains("Copyright (c) .NET Foundation and Contributors");
    }

    /// <summary>Returns a value that the project file adds to the assembly.</summary>
    internal static string Read(string key) => typeof(PackageTests).Assembly
        .GetCustomAttributes<AssemblyMetadataAttribute>()
        .Single(attribute => attribute.Key == key).Value!;
}

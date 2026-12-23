using System.Reflection;
using System.Xml.Linq;

namespace Route127.Azure.PackageConsumer;

/// <summary>What is in the package. The tests in <c>Examples</c> use it.</summary>
public class PackageTests
{
    /// <summary>In milliseconds. Only stops a test that hangs.</summary>
    internal const int HangLimit = 60_000;

    internal static readonly string PackageDirectory = GetMetadata("PackageDirectory");

    /// <summary>Returns a value that the project file adds to the assembly.</summary>
    internal static string GetMetadata(string key) => typeof(PackageTests).Assembly
        .GetCustomAttributes<AssemblyMetadataAttribute>()
        .Single(attribute => attribute.Key == key).Value!;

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

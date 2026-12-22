using Route127.Tests.Shared;

namespace Route127.Azure.Broker.Tests;

public class DependencyTests
{
    [Test]
    public async Task References_no_other_Route127_project()
    {
        var unexpected = LibraryUnderTest.GetReferencedAssemblyNames()
            .Where(name => name.StartsWith("Route127.", StringComparison.Ordinal));

        await Assert.That(unexpected).IsEmpty();
    }

    [Test]
    public async Task References_no_web_framework_or_AMQP_library()
    {
        var forbidden = LibraryUnderTest.GetReferencedAssemblyNames()
            .Where(name => name.StartsWith("Microsoft.AspNetCore.", StringComparison.Ordinal)
                || name is "Microsoft.Azure.Amqp" or "AMQPNetLite" or "AMQPNetLite.Core");

        await Assert.That(forbidden).IsEmpty();
    }

    /// <summary>
    /// Open, Begin, Transfer, End and Close are performatives too, but also ordinary words that describe transactions,
    /// forwarding and consumers. Only a type with exactly such a name would be named after the performative.
    /// </summary>
    [Test]
    public async Task Names_nothing_after_an_AMQP_performative()
    {
        string[] performatives = ["Open", "Begin", "Attach", "Flow", "Transfer", "Disposition", "Detach", "End", "Close"];
        string[] unambiguous = ["Attach", "Flow", "Disposition", "Detach", "Performative", "Amqp"];

        var (types, members) = LibraryUnderTest.GetDefinedNames();
        var unexpected = types.Where(performatives.Contains)
            .Concat(types.Concat(members).Where(name => unambiguous.Any(word => name.Contains(word, StringComparison.Ordinal))));

        await Assert.That(types).Contains("IBroker");
        await Assert.That(members).Contains("TryDeliver");
        await Assert.That(unexpected).IsEmpty();
    }
}

using Route127.Tests.Shared;

namespace Route127.Azure.Tests;

public class DependencyTests
{
    [Test]
    public async Task References_only_the_allowed_Route127_projects()
    {
        string[] allowed = ["Route127.Amqp", "Route127.Amqp.Server", "Route127.Azure.Broker", "Route127.Azure.Filters", "Route127.Azure.Protocol", "Route127.Azure.Admin"];

        var unexpected = LibraryUnderTest.GetReferencedAssemblyNames()
            .Where(name => name.StartsWith("Route127.", StringComparison.Ordinal))
            .Except(allowed);

        await Assert.That(unexpected).IsEmpty();
    }
}

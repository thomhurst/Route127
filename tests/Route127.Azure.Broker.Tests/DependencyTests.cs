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
}

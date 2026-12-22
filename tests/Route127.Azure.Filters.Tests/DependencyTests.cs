using Route127.Tests.Shared;

namespace Route127.Azure.Filters.Tests;

public class DependencyTests
{
    [Test]
    public async Task References_only_the_allowed_Route127_projects()
    {
        string[] allowed = ["Route127.Azure.Broker"];

        var unexpected = LibraryUnderTest.GetReferencedAssemblyNames()
            .Where(name => name.StartsWith("Route127.", StringComparison.Ordinal))
            .Except(allowed);

        await Assert.That(unexpected).IsEmpty();
    }

    [Test]
    public async Task References_no_other_library_and_no_expression_trees_regular_expressions_or_reflection()
    {
        var unexpected = LibraryUnderTest.GetReferencedAssemblyNames()
            .Where(name => (!name.StartsWith("Route127.", StringComparison.Ordinal) && !name.StartsWith("System.", StringComparison.Ordinal))
                || name is "System.Linq.Expressions" or "System.Text.RegularExpressions"
                || name.StartsWith("System.Reflection", StringComparison.Ordinal));

        await Assert.That(unexpected).IsEmpty();
    }
}

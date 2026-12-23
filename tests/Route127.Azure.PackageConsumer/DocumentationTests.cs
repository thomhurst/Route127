namespace Route127.Azure.PackageConsumer;

/// <summary>Checks that the C# code in the documentation is the code that the tests in <c>Examples</c> run.</summary>
public class DocumentationTests
{
    // The only code that the pages may have, in this order.
    private static readonly string[] Examples = ["SendAndReceive.cs", "EndALock.cs"];

    [Test]
    public Task Page_has_the_tested_examples() =>
        AssertHasExamples(Path.Combine(PackageTests.GetMetadata("DocumentationDirectory"), "in-process.md"));

    [Test]
    public Task Package_readme_has_the_tested_examples() =>
        AssertHasExamples(Path.Combine(PackageTests.PackageDirectory, "README.md"));

    private static Task AssertHasExamples(string page) =>
        ExampleCode.AssertPageHasExamples(page, PackageTests.GetMetadata("ExamplesDirectory"), Examples);
}

using Route127.Azure.PackageConsumer;

namespace Route127.Azure.ContainerPackageConsumer;

/// <summary>Checks that the C# code in the documentation and in the READMEs of the packages is the code in <c>Examples</c>, which compiles with the packages.</summary>
public class DocumentationTests
{
    [Test]
    [Arguments("aspire.md", new[] { "AppHost.cs", "WorkerClient.cs", "AppHostOptions.cs", "AppHostSqlFilter.cs", "AppHostAdministration.cs" })]
    [Arguments("testcontainers.md", new[] { "StartAContainer.cs" })]
    public Task Page_has_the_compiled_examples(string page, string[] examples) =>
        ExampleCode.AssertPageHasExamples(
            Path.Combine(PackageTests.Read("DocumentationDirectory"), page),
            PackageTests.Read("ExamplesDirectory"),
            examples);

    [Test]
    [Arguments("Route127.Azure.Aspire.Hosting", new[] { "AppHost.cs", "AppHostOptions.cs", "AppHostSqlFilter.cs" })]
    [Arguments("Route127.Azure.Testcontainers", new[] { "StartAContainer.cs" })]
    public Task Package_readme_has_the_compiled_examples(string package, string[] examples) =>
        ExampleCode.AssertPageHasExamples(
            Path.Combine(PackageTests.Read(package), "README.md"),
            PackageTests.Read("ExamplesDirectory"),
            examples);
}

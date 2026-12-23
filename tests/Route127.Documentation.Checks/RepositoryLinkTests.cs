using System.Diagnostics;
using System.Reflection;

// The same limit as in Shared/HangLimit.cs, which also needs the code of the fuzz tests.
[assembly: Timeout(5 * 60_000)]

namespace Route127.Documentation.Checks;

public class RepositoryLinkTests
{
    private static readonly string Repository = typeof(RepositoryLinkTests).Assembly
        .GetCustomAttributes<AssemblyMetadataAttribute>()
        .Single(attribute => attribute.Key == "RepositoryDirectory").Value!;

    [Test]
    public async Task Every_link_between_the_files_of_the_repository_leads_somewhere(CancellationToken cancellationToken)
    {
        var files = await GetTrackedFilesAsync(cancellationToken);
        await Assert.That(files).Contains("README.md");

        var broken = new LinkChecker(files, file => File.ReadAllText(Path.Combine(Repository, file))).FindBrokenLinks();

        if (broken.Count > 0)
        {
            Assert.Fail($"{broken.Count} broken links:{Environment.NewLine}{string.Join(Environment.NewLine, broken)}");
        }
    }

    /// <summary>Returns the files that Git tracks, without those that are deleted but not committed yet.</summary>
    private static async Task<string[]> GetTrackedFilesAsync(CancellationToken cancellationToken)
    {
        using var git = Process.Start(new ProcessStartInfo("git", ["-C", Repository, "ls-files", "-z"]) { RedirectStandardOutput = true })!;
        var output = await git.StandardOutput.ReadToEndAsync(cancellationToken);
        await git.WaitForExitAsync(cancellationToken);
        await Assert.That(git.ExitCode).IsEqualTo(0);

        return [.. output.Split('\0', StringSplitOptions.RemoveEmptyEntries).Where(file => File.Exists(Path.Combine(Repository, file)))];
    }
}

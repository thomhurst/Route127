using System.Diagnostics;
using System.Globalization;
using System.Runtime;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Route127.Bench.Common;

/// <summary>The limits of the server container. Null means that no limit was set.</summary>
public sealed record ContainerLimits(double? Cpus, string? Memory);

/// <summary>
/// Where and how a run took place. A fact that could not be found out is null, so a reader can tell it from a real
/// value.
/// </summary>
public sealed record EnvironmentFacts
{
    public string? Commit { get; init; }

    /// <summary>True when the working tree had changes that are not in <see cref="Commit"/>.</summary>
    public bool? UncommittedChanges { get; init; }

    /// <summary>Describes the machine. Hosted runners are shared, so their absolute numbers are noisy.</summary>
    public string? Runner { get; init; }

    public string? Image { get; init; }

    public string? ImageDigest { get; init; }

    public string? ServerDotnetVersion { get; init; }

    public string? ServerGcMode { get; init; }

    /// <summary>Environment variables that the run added to the server container.</summary>
    public string? ServerEnvironment { get; init; }

    /// <summary><c>tcp</c>, or <c>tls</c> when the clients encrypt the connection to the server container.</summary>
    public string? Transport { get; init; }

    public string? ToolDotnetVersion { get; init; }

    public string? ToolGcMode { get; init; }

    public string? CpuModel { get; init; }

    public int? CpuCount { get; init; }

    public string? Architecture { get; init; }

    public string? Kernel { get; init; }

    public string? DockerVersion { get; init; }

    public string? TransparentHugePages { get; init; }

    public ContainerLimits? ContainerLimits { get; init; }

    /// <summary>The load averages over 1, 5 and 15 minutes when the run started.</summary>
    public double[]? LoadAverageAtStart { get; init; }

    /// <summary>
    /// Reads the facts of the machine, or of the container that this process runs in. A container shares the kernel of
    /// its host, so it sees the facts that matter to a server in another container.
    /// </summary>
    public static EnvironmentFacts ReadLocal() => new()
    {
        ToolDotnetVersion = System.Environment.Version.ToString(),
        ToolGcMode = DescribeGcMode(),
        CpuModel = ReadCpuModel(),
        CpuCount = System.Environment.ProcessorCount,
        Architecture = RuntimeInformation.OSArchitecture.ToString().ToLowerInvariant(),
        Kernel = ReadFile("/proc/sys/kernel/osrelease") ?? RunOrNull("uname", "-r"),
        TransparentHugePages = ProcFs.ParseSelectedOption(ReadFile("/sys/kernel/mm/transparent_hugepage/enabled")),
        LoadAverageAtStart = ReadLoadAverage(),
    };

    /// <summary>Reads the facts that only the host knows: the commit, the runner and the Docker version.</summary>
    public static async Task<EnvironmentFacts> ReadHostAsync(CancellationToken cancellationToken)
    {
        var hosted = System.Environment.GetEnvironmentVariable("RUNNER_ENVIRONMENT") == "github-hosted";
        var status = RunOrNull("git", "status", "--porcelain");

        return new EnvironmentFacts
        {
            Commit = RunOrNull("git", "rev-parse", "HEAD"),
            UncommittedChanges = status is null ? null : status.Length > 0,
            Runner = hosted
                ? $"GitHub-hosted runner {System.Environment.GetEnvironmentVariable("ImageOS")}: shared, so absolute numbers are noisy"
                : "local machine",
            CpuModel = OperatingSystem.IsMacOS() ? ReadCpuModel() : null,
            DockerVersion = await Docker.TryRunAsync(["version", "--format", "{{.Server.Version}}"], cancellationToken),
        };
    }

    /// <summary>Returns these facts, with every gap filled from <paramref name="other"/>.</summary>
    public EnvironmentFacts Or(EnvironmentFacts other) => new()
    {
        Commit = Commit ?? other.Commit,
        UncommittedChanges = UncommittedChanges ?? other.UncommittedChanges,
        Runner = Runner ?? other.Runner,
        Image = Image ?? other.Image,
        ImageDigest = ImageDigest ?? other.ImageDigest,
        ServerDotnetVersion = ServerDotnetVersion ?? other.ServerDotnetVersion,
        ServerGcMode = ServerGcMode ?? other.ServerGcMode,
        ServerEnvironment = ServerEnvironment ?? other.ServerEnvironment,
        Transport = Transport ?? other.Transport,
        ToolDotnetVersion = ToolDotnetVersion ?? other.ToolDotnetVersion,
        ToolGcMode = ToolGcMode ?? other.ToolGcMode,
        CpuModel = CpuModel ?? other.CpuModel,
        CpuCount = CpuCount ?? other.CpuCount,
        Architecture = Architecture ?? other.Architecture,
        Kernel = Kernel ?? other.Kernel,
        DockerVersion = DockerVersion ?? other.DockerVersion,
        TransparentHugePages = TransparentHugePages ?? other.TransparentHugePages,
        ContainerLimits = ContainerLimits ?? other.ContainerLimits,
        LoadAverageAtStart = LoadAverageAtStart ?? other.LoadAverageAtStart,
    };

    /// <summary>True when this process was compiled with Native AOT.</summary>
    public static bool IsNativeAot => !RuntimeFeature.IsDynamicCodeSupported;

    private static string DescribeGcMode()
    {
        var concurrent = GCSettings.LatencyMode == GCLatencyMode.Batch ? "non-concurrent" : "concurrent";
        return $"{(GCSettings.IsServerGC ? "server" : "workstation")}, {concurrent}";
    }

    private static string? ReadCpuModel() => OperatingSystem.IsMacOS()
        ? RunOrNull("sysctl", "-n", "machdep.cpu.brand_string")
        : ProcFs.ParseCpuModel(ReadFile("/proc/cpuinfo"));

    private static double[]? ReadLoadAverage()
    {
        // macOS prints "{ 1.23 4.56 7.89 }".
        var text = ReadFile("/proc/loadavg") ?? RunOrNull("sysctl", "-n", "vm.loadavg")?.Trim('{', '}', ' ');
        return text?.Split(' ', StringSplitOptions.RemoveEmptyEntries)
            .Take(3)
            .Select(value => double.Parse(value, CultureInfo.InvariantCulture))
            .ToArray();
    }

    private static string? ReadFile(string path) => File.Exists(path) ? File.ReadAllText(path).Trim() : null;

    private static string? RunOrNull(string fileName, params string[] arguments)
    {
        try
        {
            using var process = Process.Start(new ProcessStartInfo(fileName, arguments)
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            })!;
            process.ErrorDataReceived += (_, _) => { };
            process.BeginErrorReadLine();
            var output = process.StandardOutput.ReadToEnd().Trim();
            process.WaitForExit();
            return process.ExitCode == 0 ? output : null;
        }
        catch (System.ComponentModel.Win32Exception)
        {
            // The program is not installed.
            return null;
        }
    }
}

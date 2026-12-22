using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Text.Json;

namespace Route127.Bench.Common;

/// <summary>What the tools need to know about an image.</summary>
public sealed record ImageFacts(
    string Reference,
    string Digest,
    IReadOnlyList<string> Command,
    string? WorkingDirectory,
    string? DotnetVersion,
    string? GcMode)
{
    /// <summary>The server's image has no <c>dotnet</c> host, because it is compiled with Native AOT.</summary>
    public string ServerMode => Path.GetFileName(Command.FirstOrDefault()) == "dotnet"
        ? ServerModes.ContainerJit
        : ServerModes.ContainerNativeAot;
}

/// <summary>Runs the Docker command line, which behaves the same on Docker Engine and Docker Desktop.</summary>
public static class Docker
{
    /// <summary>The image that the tools run in when they need to be inside Docker's network and kernel.</summary>
    public const string ToolImage = "mcr.microsoft.com/dotnet/runtime:11.0";

    /// <summary>Marks every container and network that the tools create.</summary>
    public const string Label = "route127-bench";

    /// <summary>Image labels for facts that cannot be read from a Native AOT executable.</summary>
    public const string DotnetVersionLabel = "route127.dotnet-version";

    /// <inheritdoc cref="DotnetVersionLabel"/>
    public const string GcModeLabel = "route127.gc-mode";

    public static async Task<string> RunAsync(IEnumerable<string> arguments, CancellationToken cancellationToken)
    {
        var (exitCode, output, error) = await ExecuteAsync(arguments, cancellationToken);
        return exitCode == 0
            ? output.Trim()
            : throw new DockerException($"docker {arguments.First()} failed with exit code {exitCode}: {error.Trim()}")
            {
                ExitCode = exitCode,
                ErrorOutput = error.Trim(),
            };
    }

    /// <summary>Returns the output, or null when the command fails or Docker is not installed.</summary>
    public static async Task<string?> TryRunAsync(IEnumerable<string> arguments, CancellationToken cancellationToken)
    {
        try
        {
            return await RunAsync(arguments, cancellationToken);
        }
        catch (DockerException)
        {
            return null;
        }
    }

    /// <summary>Starts a command and leaves its output to the caller.</summary>
    public static Process Start(IEnumerable<string> arguments, bool redirectOutput)
    {
        try
        {
            return Process.Start(new ProcessStartInfo("docker", arguments)
            {
                RedirectStandardOutput = redirectOutput,
                RedirectStandardError = redirectOutput,
            })!;
        }
        catch (System.ComponentModel.Win32Exception exception)
        {
            throw new DockerException("Docker is not installed.", exception);
        }
    }

    public static async Task<ImageFacts> InspectImageAsync(string image, CancellationToken cancellationToken)
    {
        using var document = JsonDocument.Parse(await RunAsync(["image", "inspect", image], cancellationToken));
        var root = document.RootElement[0];
        var config = root.GetProperty("Config");
        var labels = ReadMap(config, "Labels");
        var environment = ReadList(config, "Env")
            .Select(entry => entry.Split('=', 2))
            .Where(parts => parts.Length == 2)
            .ToDictionary(parts => parts[0], parts => parts[1]);

        return new ImageFacts(
            image,
            root.GetProperty("Id").GetString()!,
            [.. ReadList(config, "Entrypoint"), .. ReadList(config, "Cmd")],
            config.TryGetProperty("WorkingDir", out var directory) ? directory.GetString() : null,
            ReadLabel(labels, DotnetVersionLabel) ?? environment.GetValueOrDefault("DOTNET_VERSION"),
            ReadLabel(labels, GcModeLabel));
    }

    /// <summary>A label is empty when the image was built without the argument that sets it.</summary>
    private static string? ReadLabel(Dictionary<string, string> labels, string name) =>
        labels.GetValueOrDefault(name) is { Length: > 0 } value ? value : null;

    /// <summary>Removes containers, and ignores the ones that do not exist.</summary>
    public static async Task RemoveContainersAsync(params string[] names) =>
        await TryRunAsync(["rm", "--force", "--volumes", .. names], CancellationToken.None);

    public static string NewName(string role) => $"route127-bench-{role}-{Guid.NewGuid():N}"[..40];

    /// <summary>Returns the options that mount the running tool into a container of <see cref="ToolImage"/>.</summary>
    /// <remarks>
    /// The build output of an application does not depend on the operating system, so the container can run the files
    /// that this process runs from.
    /// </remarks>
    public static string[] MountTool() => ["--volume", $"{AppContext.BaseDirectory.TrimEnd('/')}:/tool:ro"];

    /// <summary>
    /// Chooses a port before Docker starts, because the start-up measurement begins before Docker could report one.
    /// </summary>
    public static int FindFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    private static async Task<(int ExitCode, string Output, string Error)> ExecuteAsync(
        IEnumerable<string> arguments,
        CancellationToken cancellationToken)
    {
        using var process = Start(arguments, redirectOutput: true);
        try
        {
            var output = process.StandardOutput.ReadToEndAsync(cancellationToken);
            var error = process.StandardError.ReadToEndAsync(cancellationToken);
            await process.WaitForExitAsync(cancellationToken);
            return (process.ExitCode, await output, await error);
        }
        catch (OperationCanceledException)
        {
            process.Kill();
            throw;
        }
    }

    private static string[] ReadList(JsonElement parent, string name) =>
        parent.TryGetProperty(name, out var list) && list.ValueKind == JsonValueKind.Array
            ? [.. list.EnumerateArray().Select(item => item.GetString()!)]
            : [];

    private static Dictionary<string, string> ReadMap(JsonElement parent, string name) =>
        parent.TryGetProperty(name, out var map) && map.ValueKind == JsonValueKind.Object
            ? map.EnumerateObject().ToDictionary(item => item.Name, item => item.Value.GetString()!)
            : [];
}

public sealed class DockerException(string message, Exception? innerException = null) : Exception(message, innerException)
{
    /// <summary>For <c>docker run</c>, this is the exit code of the program in the container.</summary>
    public int? ExitCode { get; init; }

    public string? ErrorOutput { get; init; }
}

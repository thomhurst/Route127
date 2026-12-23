using System.Text.Json;
using System.Text.Json.Serialization;

namespace Route127.Bench.Common;

/// <summary>How the measured code ran. Results with different modes are never compared.</summary>
public static class ServerModes
{
    /// <summary>A Native AOT executable in a container. This is how users run Route127.</summary>
    public const string ContainerNativeAot = "container-native-aot";

    /// <summary>A container whose command starts the <c>dotnet</c> host.</summary>
    public const string ContainerJit = "container-jit";

    /// <summary>In the process of the benchmark, on the normal runtime.</summary>
    public const string InProcessJit = "in-process-jit";

    /// <summary>In the process of the benchmark, compiled with Native AOT.</summary>
    public const string InProcessNativeAot = "in-process-native-aot";

    /// <summary>A server that the tool did not start and knows nothing about.</summary>
    public const string External = "external";
}

/// <summary>Says which direction of a metric is an improvement.</summary>
[JsonConverter(typeof(JsonStringEnumConverter<Better>))]
public enum Better
{
    [JsonStringEnumMemberName("lower")]
    Lower,

    [JsonStringEnumMemberName("higher")]
    Higher,

    /// <summary>The metric describes the run and is not a result.</summary>
    [JsonStringEnumMemberName("neither")]
    Neither,
}

/// <summary>One measured number. A value that could not be measured is null, and <paramref name="Note"/> says why.</summary>
public sealed record Metric(string Name, string Unit, double? Value, Better Better, string? Note = null);

/// <summary>One reading of the values that change during a run. Only the mixed soak run reads the four from <paramref name="ServerConnections"/>.</summary>
/// <param name="UnixSeconds">The time of day of <paramref name="Messages"/>, so that another tool can count the messages of its own window.</param>
public sealed record MemorySample(
    double ElapsedSeconds,
    long Messages,
    long ToolWorkingSetBytes,
    long? ServerRssBytes,
    long? ServerCgroupBytes,
    long? ServerConnections = null,
    long? ServerLinks = null,
    long? ServerMessages = null,
    long? ServerCountedBytes = null,
    double? UnixSeconds = null);

/// <summary>The result of one run of one tool.</summary>
public sealed record BenchResult
{
    public const int CurrentSchemaVersion = 1;

    public required int SchemaVersion { get; init; }

    /// <summary><c>micro</c>, <c>load</c> or <c>footprint</c>.</summary>
    public required string Tool { get; init; }

    public required string Scenario { get; init; }

    /// <summary>One of <see cref="ServerModes"/>.</summary>
    public required string ServerMode { get; init; }

    public required DateTimeOffset StartedAt { get; init; }

    /// <summary>Why the run is not valid, or null. The numbers of a failed run mean nothing.</summary>
    public required string? Failure { get; init; }

    public required EnvironmentFacts Environment { get; init; }

    public required SortedDictionary<string, string> Parameters { get; init; }

    public required IReadOnlyList<Metric> Metrics { get; init; }

    public IReadOnlyList<MemorySample>? MemorySamples { get; init; }

    public void Write(string path)
    {
        if (Path.GetDirectoryName(Path.GetFullPath(path)) is { Length: > 0 } directory)
        {
            Directory.CreateDirectory(directory);
        }

        File.WriteAllText(path, JsonSerializer.Serialize(this, BenchJson.Default.BenchResult) + "\n");
    }

    public static BenchResult Read(string path)
    {
        BenchResult? result;
        try
        {
            result = JsonSerializer.Deserialize(File.ReadAllText(path), BenchJson.Default.BenchResult);
        }
        catch (JsonException exception)
        {
            throw new InvalidDataException($"{path} is not a result file: {exception.Message}", exception);
        }

        return result switch
        {
            null => throw new InvalidDataException($"{path} is not a result file."),
            { SchemaVersion: not CurrentSchemaVersion } => throw new InvalidDataException(
                $"{path} has schema version {result.SchemaVersion}. This tool reads version {CurrentSchemaVersion}."),
            _ => result,
        };
    }
}

[JsonSourceGenerationOptions(
    WriteIndented = true,
    NewLine = "\n",
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    RespectNullableAnnotations = true)]
[JsonSerializable(typeof(BenchResult))]
[JsonSerializable(typeof(EnvironmentFacts))]
public sealed partial class BenchJson : JsonSerializerContext;

using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

/// <summary>Measures every row of the footprint table for one image.</summary>
internal static class FootprintRun
{
    private static readonly TimeSpan ReadyLimit = TimeSpan.FromSeconds(30);

    public static async Task<BenchResult> MeasureAsync(
        ServerContainer server,
        FootprintOptions options,
        Action<string> log,
        CancellationToken cancellationToken)
    {
        var startedAt = TimeProvider.System.GetUtcNow();
        var environment = await ReadEnvironmentAsync(server, cancellationToken);

        log("Measuring the binary and the image");
        var metrics = new List<Metric> { await MeasureBinaryAsync(server.Image, cancellationToken) };
        metrics.AddRange(await MeasureImageAsync(server.Image.Reference, cancellationToken));

        log($"Starting the process {options.ProcessRuns} times");
        var (processStarts, discarded) = await MeasureProcessStartAsync(server, options.ProcessRuns, cancellationToken);
        if (discarded > 0)
        {
            log($"Did not use {discarded} more process starts, because the probe saw them too late");
        }

        metrics.AddRange(Summarise("process-start", processStarts, FootprintOptions.MinimumProcessRuns));

        log($"Starting the container {options.ContainerRuns} times");
        metrics.AddRange(Summarise("container-start", await MeasureContainerStartAsync(server, options.ContainerRuns, cancellationToken), FootprintOptions.MinimumContainerRuns));

        // A fresh server for each part, because memory that an earlier part used may not be returned.
        log($"Reading the memory of {options.IdleRuns} idle servers");
        var idle = new List<MemoryRow>();
        for (var run = 0; run < options.IdleRuns; run++)
        {
            idle.AddRange(await MeasureMemoryAsync(server, MemoryPhase.Idle, options, cancellationToken));
        }

        log($"The RSS of each was {string.Join(", ", idle.Select(row => row.RssBytes))} bytes");
        metrics.AddRange(ToMetrics(MedianOf(idle)));
        log("Reading the memory with idle connections");
        metrics.AddRange((await MeasureMemoryAsync(server, MemoryPhase.Connections, options, cancellationToken)).SelectMany(ToMetrics));
        log("Reading the memory with messages held and after they are drained");
        metrics.AddRange((await MeasureMemoryAsync(server, MemoryPhase.Messages, options, cancellationToken)).SelectMany(ToMetrics));

        return new BenchResult
        {
            SchemaVersion = BenchResult.CurrentSchemaVersion,
            Tool = "footprint",
            Scenario = "footprint",
            ServerMode = server.Image.ServerMode,
            StartedAt = startedAt,
            Failure = null,
            Environment = environment,
            Parameters = new(StringComparer.Ordinal)
            {
                ["connections"] = Format(options.Connections),
                ["containerRuns"] = Format(options.ContainerRuns),
                ["drainSettleSeconds"] = Format(options.DrainSettle.TotalSeconds),
                ["entity"] = options.Queue,
                ["idleRuns"] = Format(options.IdleRuns),
                ["messageBytes"] = Format(options.MessageBytes),
                ["messages"] = Format(options.Messages),
                ["processRuns"] = Format(options.ProcessRuns),
                ["ready"] = "health",
                ["settleSeconds"] = Format(options.Settle.TotalSeconds),
            },
            Metrics = metrics,
        };
    }

    /// <summary>Gets the image of the tool, and describes the machine and the server.</summary>
    internal static async Task<EnvironmentFacts> ReadEnvironmentAsync(ServerContainer server, CancellationToken cancellationToken)
    {
        // Without a network, a copy that exists already is good enough.
        await Docker.TryRunAsync(["pull", "--quiet", Docker.ToolImage], cancellationToken);
        var kernel = JsonSerializer.Deserialize(
            await Docker.RunAsync(["run", "--rm", .. Docker.MountTool(), Docker.ToolImage, .. ToolCommand("environment")], cancellationToken),
            BenchJson.Default.EnvironmentFacts)!;
        var host = await EnvironmentFacts.ReadHostAsync(cancellationToken);
        return host.Or(server.ToFacts()).Or(kernel);
    }

    internal static string Format(double value) => value.ToString(CultureInfo.InvariantCulture);

    private static async Task<Metric> MeasureBinaryAsync(ImageFacts image, CancellationToken cancellationToken)
    {
        const string name = "binary-size";
        var path = image.Command.FirstOrDefault();
        if (path is null || !path.StartsWith('/'))
        {
            return new Metric(name, "bytes", null, Better.Lower, $"The command of the image, '{path}', is not the absolute path of an executable.");
        }

        var container = Docker.NewName("binary");
        var copy = Path.Combine(Path.GetTempPath(), container);
        try
        {
            await Docker.RunAsync(["create", "--name", container, "--label", Docker.Label, image.Reference], cancellationToken);
            await Docker.RunAsync(["cp", "--follow-link", $"{container}:{path}", copy], cancellationToken);
            var file = await File.ReadAllBytesAsync(copy, cancellationToken);
            return ElfFile.IsStripped(file) switch
            {
                true => new Metric(name, "bytes", file.Length, Better.Lower),
                false => new Metric(name, "bytes", null, Better.Lower, $"{path} is not stripped, so its size includes symbols."),
                null => new Metric(name, "bytes", null, Better.Lower, $"{path} is not a 64-bit ELF executable."),
            };
        }
        finally
        {
            await Docker.RemoveContainersAsync(container);
            File.Delete(copy);
        }
    }

    private static async Task<Metric[]> MeasureImageAsync(string image, CancellationToken cancellationToken)
    {
        var size = await ImageSize.MeasureAsync(image, cancellationToken);
        return
        [
            new Metric("image-size-compressed", "bytes", size.CompressedBytes, Better.Lower, size.CompressedIsEstimate
                ? "Docker stores this image uncompressed. This is the size of its layers after gzip."
                : null),
            new Metric("image-size-uncompressed", "bytes", size.UncompressedBytes, Better.Lower),
        ];
    }

    /// <summary>
    /// Times the server from the moment that its executable starts. The probe container runs first and shares its
    /// process and network namespaces with the server, so it sees the process appear and reaches it without Docker's
    /// port forwarding. Docker's own work before that moment is not included. A start that the probe saw too late is
    /// discarded and repeated. On a machine that is too busy, fewer times than asked for remain.
    /// </summary>
    private static async Task<(List<double> Milliseconds, int Discarded)> MeasureProcessStartAsync(ServerContainer server, int runs, CancellationToken cancellationToken)
    {
        var probe = Docker.NewName("probe");
        var target = Docker.NewName("server");
        var results = new List<double>();
        var discarded = 0;
        using var process = Docker.Start(
            [
                "run", "--rm", "--name", probe, "--label", Docker.Label, "--network", "none", .. Docker.MountTool(), Docker.ToolImage,
                .. ToolCommand("start", "--command", server.Image.Command[0], "--runs", runs.ToString(CultureInfo.InvariantCulture)),
            ],
            redirectOutput: true);
        var errors = process.StandardError.ReadToEndAsync(cancellationToken);
        try
        {
            while (await process.StandardOutput.ReadLineAsync(cancellationToken) is { } line)
            {
                if (line == StartProbe.Waiting)
                {
                    await Docker.RunAsync(server.RunArguments(target, "--pid", $"container:{probe}", "--network", $"container:{probe}"), cancellationToken);
                }
                else
                {
                    if (line == StartProbe.Discarded)
                    {
                        discarded++;
                    }
                    else
                    {
                        results.Add(double.Parse(line, CultureInfo.InvariantCulture));
                    }

                    await Docker.RemoveContainersAsync(target);
                }
            }

            return results.Count == runs || results.Count + discarded == StartProbe.MaximumAttempts(runs)
                ? (results, discarded)
                : throw new InvalidOperationException($"The server did not start. {await errors}\n{await ServerContainer.DescribeFailureAsync(target)}");
        }
        catch (DockerException exception)
        {
            // The server cannot start without the namespaces of the probe, so the cause can be that the probe ended.
            // Removing the probe ends its output.
            await Docker.RemoveContainersAsync(probe);
            throw new InvalidOperationException($"{exception.Message}\n{await errors}".TrimEnd(), exception);
        }
        finally
        {
            await Docker.RemoveContainersAsync(target, probe);
        }
    }

    /// <summary>Times the server from <c>docker run</c> until it answers through a published port.</summary>
    private static async Task<List<double>> MeasureContainerStartAsync(ServerContainer server, int runs, CancellationToken cancellationToken)
    {
        var results = new List<double>();
        for (var run = 0; run < runs; run++)
        {
            var name = Docker.NewName("server");
            var port = Docker.FindFreePort();
            try
            {
                var start = Stopwatch.GetTimestamp();
                var started = Docker.RunAsync(server.RunArguments(name, "--publish", $"127.0.0.1:{port}:{HealthProbe.DefaultPort}"), cancellationToken);
                var ready = Task.Run(() => HealthProbe.WaitUntilReady("127.0.0.1", port, ReadyLimit, cancellationToken), cancellationToken);
                await started;
                results.Add(Stopwatch.GetElapsedTime(start, await ready).TotalMilliseconds);
            }
            catch (TimeoutException exception)
            {
                throw new InvalidOperationException($"{exception.Message} {await ServerContainer.DescribeFailureAsync(name)}", exception);
            }
            finally
            {
                await Docker.RemoveContainersAsync(name);
            }
        }

        return results;
    }

    /// <summary>
    /// Gives null when there is no usable time, which happens when the probe discarded every start, and says so in the
    /// note.
    /// </summary>
    internal static IEnumerable<Metric> Summarise(string name, List<double> milliseconds, int minimumRuns)
    {
        var note = milliseconds.Count < minimumRuns ? $"From {milliseconds.Count} runs. A usable result needs at least {minimumRuns}." : null;
        yield return new Metric($"{name}-p50", "ms", milliseconds.Count == 0 ? null : Percentiles.NearestRank(milliseconds, 50), Better.Lower, note);
        yield return new Metric($"{name}-p95", "ms", milliseconds.Count == 0 ? null : Percentiles.NearestRank(milliseconds, 95), Better.Lower, note);
    }

    /// <summary>Takes the median of each value. One server that needed more memory than the others does not change it.</summary>
    internal static MemoryRow MedianOf(IReadOnlyList<MemoryRow> rows)
    {
        return new MemoryRow(rows[0].Name, Median(row => row.RssBytes), Median(row => row.CgroupBytes), rows[0].Note);

        long? Median(Func<MemoryRow, long?> read)
        {
            var values = rows.Select(read).OfType<long>().Select(value => (double)value).ToArray();
            return values.Length == rows.Count ? (long)Percentiles.Median(values) : null;
        }
    }

    /// <param name="server">The server to start.</param>
    /// <param name="phase">What to measure.</param>
    /// <param name="options">The settings.</param>
    /// <param name="cancellationToken">Stops the measurement.</param>
    /// <param name="measured">Gets the name of the server container before it is removed.</param>
    internal static async Task<List<MemoryRow>> MeasureMemoryAsync(
        ServerContainer server,
        MemoryPhase phase,
        FootprintOptions options,
        CancellationToken cancellationToken,
        Func<string, Task>? measured = null)
    {
        var output = await RunProbeAsync(
            server,
            "memory",
            ["--phase", phase.ToString(), "--options", JsonSerializer.Serialize(options, FootprintJson.Default.FootprintOptions)],
            cancellationToken,
            measured);
        return JsonSerializer.Deserialize(output, FootprintJson.Default.ListMemoryRow)!;
    }

    /// <summary>Starts a server, and returns the output of a probe in a container that shares its process and network namespaces.</summary>
    /// <param name="server">The server to start.</param>
    /// <param name="command">The probe to run.</param>
    /// <param name="arguments">The arguments of the probe.</param>
    /// <param name="cancellationToken">Stops the measurement.</param>
    /// <param name="measured">Gets the name of the server container before it is removed.</param>
    /// <exception cref="InvalidOperationException">The probe failed. The message has the state of the server.</exception>
    internal static async Task<string> RunProbeAsync(
        ServerContainer server,
        string command,
        string[] arguments,
        CancellationToken cancellationToken,
        Func<string, Task>? measured = null)
    {
        var name = Docker.NewName("server");
        var probe = Docker.NewName("probe");
        try
        {
            await Docker.RunAsync(server.RunArguments(name), cancellationToken);
            var output = await Docker.RunAsync(
                [
                    "run", "--rm", "--name", probe, "--label", Docker.Label, "--pid", $"container:{name}", "--network", $"container:{name}", "--cgroupns", "host",
                    .. Docker.MountTool(), Docker.ToolImage, .. ToolCommand(command, arguments),
                ],
                cancellationToken);
            if (measured is not null)
            {
                await measured(name);
            }

            return output;
        }
        catch (DockerException exception)
        {
            throw new InvalidOperationException($"{exception.Message}\n{await ServerContainer.DescribeFailureAsync(name)}", exception);
        }
        finally
        {
            await Docker.RemoveContainersAsync(probe, name);
        }
    }

    internal static IEnumerable<Metric> ToMetrics(MemoryRow row)
    {
        yield return new Metric($"{row.Name}-rss", "bytes", row.RssBytes, Better.Lower, row.Note);
        yield return new Metric($"{row.Name}-cgroup", "bytes", row.CgroupBytes, Better.Lower, row.Note
            ?? (row.CgroupBytes is null ? "The cgroup of the server is not readable. This needs cgroup version 2." : null));
    }

    private static string[] ToolCommand(string probe, params string[] arguments) =>
        ["dotnet", "/tool/Route127.Bench.Footprint.dll", "probe", probe, .. arguments];
}

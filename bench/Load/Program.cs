using System.CommandLine;
using System.Globalization;
using System.Text.Json;
using Route127.Bench.Common;
using Route127.Bench.Load.Mixed;
using Route127.Bench.Load.Raw;

namespace Route127.Bench.Load;

internal static class Program
{
    private const int FailedExitCode = 1;

    internal static async Task<int> Main(string[] arguments)
    {
        var root = new RootCommand("Measures the throughput and latency of Route127.Azure, and compares results.")
        {
            CreateRunCommand(LoadMode.Throughput, "Closed loop: keeps a fixed number of operations in flight and reports messages per second."),
            CreateRunCommand(LoadMode.Latency, "Open loop: sends at a fixed rate and reports latency percentiles."),
            CreateRunCommand(LoadMode.Soak, "A long closed loop that samples memory every 10 seconds."),
            CreateMixedSoakCommand(),
            CreateCompareCommand(),
            CreateCheckCommand(),
            CreateLatencyPartsCommand(),
            CreateClientCommand(),
            CreateMixedSoakClientCommand(),
        };

        try
        {
            return await root.Parse(arguments).InvokeAsync(new InvocationConfiguration { EnableDefaultExceptionHandler = false });
        }
        catch (UnsupportedTargetException exception)
        {
            await Console.Error.WriteLineAsync(exception.Message);
            return ContainerSetup.UnsupportedExitCode;
        }
        catch (Exception exception) when (exception is DockerException or InvalidOperationException or InvalidDataException or IOException or TimeoutException)
        {
            await Console.Error.WriteLineAsync(exception.Message);
            return FailedExitCode;
        }
    }

    private static Command CreateRunCommand(LoadMode mode, string description)
    {
        var image = new Option<string?>("--image") { Description = "Start this server image with the limits below, and the client in a second container." };
        var target = new Option<string?>("--target") { Description = "The connection string of a Route127 server that is running already." };
        var inProcess = new Option<bool>("--in-process") { Description = "Run the AMQP engine and the broker in this process, without sockets. Uses the raw client." };
        var client = new Option<string?>("--client") { Description = "sdk is the official .NET SDK, and the default. raw is a small AMQP client that uses less CPU time." };
        client.AcceptOnlyFromAmong(ClientTypes.Sdk, ClientTypes.Raw);
        var preset = new Option<string>("--preset") { Description = "The scenario.", Required = true };
        preset.AcceptOnlyFromAmong([.. Preset.All.Select(item => item.Name)]);
        var entity = new Option<string?>("--entity") { Description = "The queue or topic. Each preset has a default, see bench/README.md." };
        var size = CreateNumber("--size", "The size of each message body in bytes.", 1_024, MessageBody.MinimumBytes);
        var messages = new Option<long?>("--messages") { Description = "Measure this many messages, instead of a duration." };
        messages.Validators.Add(result =>
        {
            if (result.GetValueOrDefault<long?>() < 1)
            {
                result.AddError("--messages must be at least 1.");
            }
        });
        var duration = CreateNumber("--duration", "Seconds to measure.", mode == LoadMode.Soak ? 600.0 : 30.0, 0.1);
        var warmUp = CreateNumber("--warm-up", "Seconds to run before the measurement.", 5.0, 0.0);
        var clients = CreateNumber("--clients", "Connections. Each has its own senders and receivers.", 1, 1);
        var queues = CreateNumber("--queues", "Queues that the clients share. With more than one, their names are the entity with -0, -1 and so on.", 1, 1);
        var inFlight = CreateNumber("--in-flight", "Operations in flight for each client.", 16, 1);
        var rate = CreateNumber("--rate", "Messages per second over all clients.", 1_000.0, 0.001);
        var held = CreateNumber("--held", $"Messages that wait in the queue {LoadOptions.HeldEntity} during the run.", 0, 0);
        var tls = new Option<bool>("--tls") { Description = "Turn TLS on in the server container, with a certificate that it creates, and use it. Needs --image." };
        var serverCpuSet = new Option<string?>("--server-cpuset") { Description = "The CPUs that the server container may use, for example 0,1. All by default." };
        var clientCpuSet = new Option<string?>("--client-cpuset") { Description = "The CPUs that the client container may use." };
        var sampleInterval = new Option<double?>("--sample-interval") { Description = "Seconds between the samples of the message count and the memory in the result. A soak has 10 by default, and other runs have no samples." };
        sampleInterval.Validators.Add(result =>
        {
            if (result.GetValueOrDefault<double?>() < 0.01)
            {
                result.AddError("--sample-interval must be at least 0.01.");
            }
        });
        var output = new Option<string>("--output") { Description = "Where to write the JSON result.", Required = true };
        var server = new ServerContainerOptions();

        var command = new Command(mode.ToString().ToLowerInvariant(), description)
        {
            image, target, inProcess, client, preset, entity, size, messages, duration, warmUp, clients, queues, inFlight, held, tls, serverCpuSet, clientCpuSet, sampleInterval, output,
        };
        if (mode == LoadMode.Latency)
        {
            command.Add(rate);
        }

        server.AddTo(command);
        command.Validators.Add(result =>
        {
            var targets = (result.GetValue(image) is null ? 0 : 1) + (result.GetValue(target) is null ? 0 : 1) + (result.GetValue(inProcess) ? 1 : 0);
            if (targets != 1)
            {
                result.AddError("Give exactly one of --image, --target and --in-process.");
            }

            if (result.GetValue(held) > 0 && result.GetValue(image) is null)
            {
                // Nothing removes the held messages, so a second run against the same server would hold more than it reports.
                result.AddError("--held needs --image, which starts a new server for each run.");
            }

            if (result.GetValue(tls) && result.GetValue(image) is null)
            {
                // The clients accept every certificate, so they must only reach a server that the tool started.
                result.AddError("--tls needs --image, which starts a server with a certificate.");
            }

            if ((result.GetValue(serverCpuSet) ?? result.GetValue(clientCpuSet)) is not null && result.GetValue(image) is null)
            {
                result.AddError("--server-cpuset and --client-cpuset need --image, because they are for its two containers.");
            }

            if (result.GetValue(queues) > 1)
            {
                if (result.GetValue(queues) > result.GetValue(clients))
                {
                    result.AddError("--queues cannot be more than --clients, because each client uses one queue.");
                }

                if (Preset.All.FirstOrDefault(item => item.Name == result.GetValue(preset)) is { Subscriptions: > 0 } or { Receive: ReceiveStyle.SessionProcessor })
                {
                    result.AddError("--queues works only with a preset for a queue without sessions.");
                }
            }

            if (result.GetValue(inProcess))
            {
                if (result.GetValue(client) == ClientTypes.Sdk)
                {
                    result.AddError("--in-process works only with the raw client, because the SDK needs a socket.");
                }

                foreach (var name in server.FindGiven(result))
                {
                    result.AddError($"{name} is for the server container, so it has no effect with --in-process.");
                }
            }
        });

        command.SetAction(async (arguments, cancellationToken) =>
        {
            var clientType = arguments.GetValue(client) ?? (arguments.GetValue(inProcess) ? ClientTypes.Raw : ClientTypes.Sdk);
            if (clientType == ClientTypes.Raw && !RawTarget.Presets.Contains(arguments.GetValue(preset)))
            {
                throw new UnsupportedTargetException(
                    $"The raw client does not support the preset {arguments.GetValue(preset)}. It supports {string.Join(", ", RawTarget.Presets)}.");
            }

            var options = new LoadOptions
            {
                Mode = mode,
                Preset = arguments.GetValue(preset)!,
                Entity = arguments.GetValue(entity) ?? Preset.All.Single(item => item.Name == arguments.GetValue(preset)).DefaultEntity,
                Client = clientType,
                MessageBytes = arguments.GetValue(size),
                Messages = arguments.GetValue(messages),
                Duration = TimeSpan.FromSeconds(arguments.GetValue(duration)),
                WarmUp = TimeSpan.FromSeconds(arguments.GetValue(warmUp)),
                Clients = arguments.GetValue(clients),
                Queues = arguments.GetValue(queues),
                InFlight = arguments.GetValue(inFlight),
                Held = arguments.GetValue(held),
                Tls = arguments.GetValue(tls),
                ServerCpuSet = arguments.GetValue(serverCpuSet),
                ClientCpuSet = arguments.GetValue(clientCpuSet),
                Rate = mode == LoadMode.Latency ? arguments.GetValue(rate) : 0,
                SampleInterval = arguments.GetValue(sampleInterval) is { } seconds ? TimeSpan.FromSeconds(seconds) : null,
            };

            var result = arguments.GetValue(image) is { } reference
                ? await ContainerSetup.RunAsync(await server.ReadAsync(arguments, reference, cancellationToken) with { Tls = options.Tls }, options, cancellationToken)
                : arguments.GetValue(target) is { } connectionString
                    ? await LoadResult.RunAsync(
                        ClientTypes.Create(clientType, connectionString),
                        options,
                        ServerModes.External,
                        await EnvironmentFacts.ReadHostAsync(cancellationToken),
                        () => null,
                        cancellationToken)
                    : await LoadResult.RunInProcessAsync(options, cancellationToken);

            result.Write(arguments.GetValue(output)!);
            Console.Write(ResultTable.Format(result));
            return result.Failure is null ? 0 : FailedExitCode;
        });
        return command;
    }

    private static Command CreateMixedSoakCommand()
    {
        var image = new Option<string>("--image") { Description = "The server image.", Required = true };
        var duration = CreateNumber("--duration", "Seconds to measure.", 3_600.0, 10.0);
        var rate = new Option<double?>("--rate") { Description = "Messages per second, instead of a part of the peak." };
        rate.Validators.Add(result =>
        {
            if (result.GetValueOrDefault<double?>() <= 0)
            {
                result.AddError("--rate must be above 0.");
            }
        });
        var load = CreateNumber("--load", "The part of the peak to use. The run measures the peak first.", 0.5, 0.01);
        var memoryChange = CreateNumber("--memory-change", "How many percent the average memory of the last quarter can differ from that of the second quarter.", 5.0, 0.0);
        var output = new Option<string>("--output") { Description = "Where to write the JSON result.", Required = true };
        var server = new ServerContainerOptions();
        var command = new Command("mixed-soak", "Uses queues, a topic, sessions, dead-lettering and expiring locks together, and checks for lost messages and leaks. Needs --server-config bench/Soak.json.")
        {
            image, duration, rate, load, memoryChange, output,
        };
        server.AddTo(command);
        command.SetAction(async (arguments, cancellationToken) =>
        {
            var time = TimeSpan.FromSeconds(arguments.GetValue(duration));
            var defaults = new MixedSoakOptions();
            var options = defaults with
            {
                Duration = time,
                Rate = arguments.GetValue(rate),
                Load = arguments.GetValue(load),
                MemoryChangePercent = arguments.GetValue(memoryChange),
                // A quarter of the run needs several samples.
                SampleInterval = TimeSpan.FromSeconds(Math.Min(defaults.SampleInterval.TotalSeconds, time.TotalSeconds / 12)),
            };
            var result = await ContainerSetup.RunMixedSoakAsync(
                await server.ReadAsync(arguments, arguments.GetValue(image)!, cancellationToken), options, cancellationToken);
            result.Write(arguments.GetValue(output)!);
            Console.Write(ResultTable.Format(result));
            return result.Failure is null ? 0 : FailedExitCode;
        });
        return command;
    }

    private static Command CreateCompareCommand()
    {
        var baseRuns = new Argument<string>("base") { Description = "A result file, or a directory with the result files of several runs." };
        var candidateRuns = new Argument<string>("candidate") { Description = "The same for the changed version." };
        var allowed = new Option<double?>("--fail-above") { Description = "Exit with code 1 when the whole interval of a throughput or a latency up to p99 is more than this many percent worse." };
        allowed.Validators.Add(result =>
        {
            if (!(result.GetValueOrDefault<double?>() is null or >= 0))
            {
                result.AddError("--fail-above must be at least 0.");
            }
        });
        var command = new Command("compare", "Compares results of any of the tools and prints a Markdown table.") { baseRuns, candidateRuns, allowed };
        command.SetAction(arguments =>
        {
            var baseResults = ResultComparer.ReadAll(arguments.GetValue(baseRuns)!);
            var candidateResults = ResultComparer.ReadAll(arguments.GetValue(candidateRuns)!);
            Console.Write(ResultComparer.Compare(baseResults, candidateResults));
            if (arguments.GetValue(allowed) is not { } allowedPercent)
            {
                return 0;
            }

            var regressions = ResultComparer.FindRegressions(baseResults, candidateResults, allowedPercent);
            var percent = allowedPercent.ToString(CultureInfo.InvariantCulture);
            Console.Write(regressions.Count == 0
                ? $"\n**Passed.** No throughput or latency up to p99 is clearly more than {percent}% worse.\n"
                : $"\n**Failed.** The limit is {percent}% worse.\n\n{string.Join("\n", regressions.Select(regression => $"- {regression}"))}\n");
            return regressions.Count == 0 ? 0 : FailedExitCode;
        });
        return command;
    }

    private static Command CreateCheckCommand()
    {
        var results = new Argument<string[]>("results")
        {
            Description = "Result files, or directories with result files. The median of the runs with the same settings is compared.",
            Arity = ArgumentArity.OneOrMore,
        };
        var budgets = new Option<string>("--budgets") { Description = "The file with the budgets.", DefaultValueFactory = _ => "bench/budgets.json" };
        var command = new Command("check", "Compares results of this tool and of the footprint tool with the budgets, and exits with code 1 for a miss.") { results, budgets };
        command.SetAction(arguments =>
        {
            // A tool that failed leaves no file. The budgets of the other tools are still compared, and its own fail.
            var paths = arguments.GetValue(results)!.Where(path => File.Exists(path) || Directory.Exists(path));
            var check = Budgets.Check(Budgets.Read(arguments.GetValue(budgets)!), [.. paths.SelectMany(ResultComparer.ReadAll)]);
            Console.Write(check.Format());
            return check.Passed ? 0 : FailedExitCode;
        });
        return command;
    }

    private static Command CreateLatencyPartsCommand()
    {
        var trace = new Argument<string>("trace") { Description = "The events that perf script printed." };
        var load = new Argument<string>("load") { Description = "The result file of the latency run that was traced." };
        var serverProcess = new Option<int>("--server-pid") { Description = "The server, as the host numbers it.", Required = true };
        var clientProcess = new Option<int>("--client-pid") { Description = "The client, as the host numbers it.", Required = true };
        var output = new Option<string>("--output") { Description = "Where to write the JSON result.", Required = true };
        var command = new Command("latency-parts", "Splits the latency of a traced run into client, server, system calls and waking threads. bench/limits.sh uses it.")
        {
            trace, load, serverProcess, clientProcess, output,
        };
        command.SetAction(arguments =>
        {
            var traced = BenchResult.Read(arguments.GetValue(load)!);
            if (traced.Failure is { } failure)
            {
                throw new InvalidDataException($"The traced run failed: {failure}");
            }

            var parts = LatencyParts.Read(File.ReadLines(arguments.GetValue(trace)!), arguments.GetValue(serverProcess), arguments.GetValue(clientProcess));
            parts.RequireMeasurement(NumberOf("rate") * NumberOf("durationSeconds"));
            var result = traced with { Scenario = traced.Scenario.Replace("latency/", "latency-parts/", StringComparison.Ordinal), Metrics = parts.ToMetrics(), MemorySamples = null };
            result.Write(arguments.GetValue(output)!);
            Console.Write(ResultTable.Format(result));

            double NumberOf(string parameter) => double.Parse(traced.Parameters[parameter], CultureInfo.InvariantCulture);
        });
        return command;
    }

    /// <summary>Runs in the client container that --image starts.</summary>
    private static Command CreateClientCommand() => CreateClientCommand("client", (host, serverMode, options, facts, cancellationToken) =>
        ContainerSetup.RunClientAsync(host, serverMode, JsonSerializer.Deserialize(options, LoadJson.Default.LoadOptions)!, facts, cancellationToken));

    private static Command CreateMixedSoakClientCommand() => CreateClientCommand("mixed-client", (host, serverMode, options, facts, cancellationToken) =>
        ContainerSetup.RunMixedSoakClientAsync(host, serverMode, JsonSerializer.Deserialize(options, MixedSoakJson.Default.MixedSoakOptions)!, facts, cancellationToken));

    private static Command CreateClientCommand(string name, Func<string, string, string, EnvironmentFacts, CancellationToken, Task<BenchResult>> run)
    {
        var host = new Option<string>("--host") { Required = true };
        var serverMode = new Option<string>("--server-mode") { Required = true };
        var options = new Option<string>("--options") { Required = true };
        var facts = new Option<string>("--facts") { Required = true };
        var command = new Command(name, "Used by the tool itself.") { host, serverMode, options, facts };
        command.Hidden = true;
        command.SetAction(async (arguments, cancellationToken) =>
        {
            var result = await run(
                arguments.GetValue(host)!,
                arguments.GetValue(serverMode)!,
                arguments.GetValue(options)!,
                JsonSerializer.Deserialize(arguments.GetValue(facts)!, BenchJson.Default.EnvironmentFacts)!,
                cancellationToken);
            Console.WriteLine(JsonSerializer.Serialize(result, BenchJson.Default.BenchResult));
        });
        return command;
    }

    private static Option<T> CreateNumber<T>(string name, string description, T defaultValue, T minimum)
        where T : struct, IComparable<T>
    {
        var option = new Option<T>(name) { Description = description, DefaultValueFactory = _ => defaultValue };
        option.Validators.Add(result =>
        {
            if (result.GetValueOrDefault<T>().CompareTo(minimum) < 0)
            {
                result.AddError($"{name} must be at least {minimum}.");
            }
        });
        return option;
    }
}

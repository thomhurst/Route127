using System.CommandLine;
using System.Globalization;
using System.Text.Json;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

internal static class Program
{
    internal static async Task<int> Main(string[] arguments)
    {
        var root = new RootCommand("Measures the size, start time and memory use of the Route127 server image.")
        {
            CreateMeasureCommand(),
            CreatePauseCommand(),
            CreateFullBudgetCommand(),
            CreateCheckCommand(),
            CreateProbeCommand(),
        };

        try
        {
            return await root.Parse(arguments).InvokeAsync(new InvocationConfiguration { EnableDefaultExceptionHandler = false });
        }
        catch (Exception exception) when (exception is DockerException or InvalidOperationException or InvalidDataException or TimeoutException)
        {
            await Console.Error.WriteLineAsync(exception.Message);
            return 1;
        }
    }

    private static Command CreateMeasureCommand()
    {
        var defaults = new FootprintOptions();
        var image = new Option<string>("--image") { Description = "The server image, which must exist locally.", Required = true };
        var output = new Option<string>("--output") { Description = "Where to write the JSON result.", Required = true };
        var processRuns = CreateCount("--process-runs", "How often to start the process.", defaults.ProcessRuns);
        var containerRuns = CreateCount("--container-runs", "How often to start the container.", defaults.ContainerRuns);
        var idleRuns = CreateCount("--idle-runs", "How many servers to start for the idle memory. The result is the median.", defaults.IdleRuns);
        var connections = CreateCount("--connections", "How many idle connections to open.", defaults.Connections);
        var messages = CreateCount("--messages", "How many messages to hold.", defaults.Messages);
        var messageBytes = CreateCount("--size", "The body size of each held message, in bytes.", defaults.MessageBytes);
        var queue = new Option<string>("--entity") { Description = "The queue to use.", DefaultValueFactory = _ => defaults.Queue };
        var settle = CreateSeconds("--settle", "Seconds to wait before a memory reading.", defaults.Settle);
        var drainSettle = CreateSeconds("--drain-settle", "Seconds to wait after the last message is settled.", defaults.DrainSettle);
        var tls = new Option<bool>("--tls") { Description = "Turn TLS on in the server, with a certificate that it creates, and use it for the connections." };
        var server = new ServerContainerOptions();

        var command = new Command("measure", "Measures every row and writes one result file.")
        {
            image, output, processRuns, containerRuns, idleRuns, connections, messages, messageBytes, queue, settle, drainSettle, tls,
        };
        server.AddTo(command);
        command.SetAction(async (arguments, cancellationToken) =>
        {
            var result = await FootprintRun.MeasureAsync(
                await server.ReadAsync(arguments, arguments.GetValue(image)!, cancellationToken) with { Tls = arguments.GetValue(tls) },
                new FootprintOptions
                {
                    ProcessRuns = arguments.GetValue(processRuns),
                    ContainerRuns = arguments.GetValue(containerRuns),
                    IdleRuns = arguments.GetValue(idleRuns),
                    Connections = arguments.GetValue(connections),
                    Messages = arguments.GetValue(messages),
                    MessageBytes = arguments.GetValue(messageBytes),
                    Queue = arguments.GetValue(queue)!,
                    Settle = TimeSpan.FromSeconds(arguments.GetValue(settle)),
                    DrainSettle = TimeSpan.FromSeconds(arguments.GetValue(drainSettle)),
                    Tls = arguments.GetValue(tls),
                },
                Console.Error.WriteLine,
                cancellationToken);
            result.Write(arguments.GetValue(output)!);
            Console.Write(ResultTable.Format(result));
            return 0;
        });
        return command;
    }

    internal static Command CreatePauseCommand()
    {
        var defaults = new FootprintOptions();
        var image = new Option<string>("--image") { Description = "The server image, which must exist locally.", Required = true };
        var output = new Option<string>("--output") { Description = "Where to write the JSON result.", Required = true };
        var messages = CreateCount("--messages", "How many messages the load peak has.", defaults.Messages);
        var kept = new Option<int>("--keep") { Description = "How many of them stay in the queue. The server gives memory back only when less than 25% of the peak is left." };
        var messageBytes = CreateCount("--size", "The body size of each message, in bytes.", defaults.MessageBytes);
        var queue = new Option<string>("--entity") { Description = "The queue to use.", DefaultValueFactory = _ => defaults.Queue };
        var drainSettle = CreateSeconds("--drain-settle", "Seconds to watch the server after the last message is settled.", defaults.DrainSettle);
        var server = new ServerContainerOptions();

        var command = new Command("pause", "Measures how long the server stands still when it gives memory back after a load peak.")
        {
            image, output, messages, kept, messageBytes, queue, drainSettle,
        };
        server.AddTo(command);
        command.Validators.Add(result =>
        {
            // GetValue would give 0 for an option that is not on the command line, because its default is not known here yet.
            var peak = result.GetResult(messages)?.GetValueOrDefault<int>() ?? defaults.Messages;
            if (result.GetValue(kept) is var number && (number < 0 || number >= peak))
            {
                result.AddError("--keep must not be negative, and must be less than --messages.");
            }
        });
        command.SetAction(async (arguments, cancellationToken) =>
        {
            var result = await PauseRun.MeasureAsync(
                await server.ReadAsync(arguments, arguments.GetValue(image)!, cancellationToken),
                new FootprintOptions
                {
                    Messages = arguments.GetValue(messages),
                    KeptMessages = arguments.GetValue(kept),
                    MessageBytes = arguments.GetValue(messageBytes),
                    Queue = arguments.GetValue(queue)!,
                    DrainSettle = TimeSpan.FromSeconds(arguments.GetValue(drainSettle)),
                },
                Console.Error.WriteLine,
                cancellationToken);
            result.Write(arguments.GetValue(output)!);
            Console.Write(ResultTable.Format(result));
            return 0;
        });
        return command;
    }

    private static Command CreateFullBudgetCommand()
    {
        var image = new Option<string>("--image") { Description = "The server image, which must exist locally.", Required = true };
        var output = new Option<string>("--output") { Description = "Where to write the JSON result.", Required = true };
        var load = new Option<FullBudgetLoad>("--load") { Description = "What fills the memory budget.", DefaultValueFactory = _ => FullBudgetLoad.Small };
        var duration = CreateSeconds("--duration", "Seconds to keep the budget full, after the first refusal.", TimeSpan.FromSeconds(60));
        var server = new ServerContainerOptions();

        var command = new Command("full-budget", "Measures the peak memory while clients keep the memory budget full. Exits with 1 when the server does not survive.")
        {
            image, output, load, duration,
        };
        server.AddTo(command);
        command.SetAction(async (arguments, cancellationToken) =>
        {
            var result = await FullBudgetRun.MeasureAsync(
                await server.ReadAsync(arguments, arguments.GetValue(image)!, cancellationToken),
                new FullBudgetOptions(arguments.GetValue(load), TimeSpan.FromSeconds(arguments.GetValue(duration))),
                cancellationToken);
            result.Write(arguments.GetValue(output)!);
            Console.Write(ResultTable.Format(result));
            return result.Failure is null ? 0 : 1;
        });
        return command;
    }

    private static Command CreateCheckCommand()
    {
        var result = new Option<string>("--result") { Description = "A result file of the measure command.", Required = true };
        var budgets = new Option<string>("--budgets") { Description = "The file with the stored values.", DefaultValueFactory = _ => "bench/Footprint/budgets.json" };
        var update = new Option<bool>("--update") { Description = "Write the measured values to the file, instead of comparing them." };
        var command = new Command("check", "Compares the sizes and the idle memory of a result with the stored values.") { result, budgets, update };
        command.SetAction(arguments =>
        {
            var measured = BenchResult.Read(arguments.GetValue(result)!);
            var path = arguments.GetValue(budgets)!;
            if (arguments.GetValue(update))
            {
                var updated = File.Exists(path) ? FootprintBudgets.Read(path) : [];
                updated.Set(measured);
                updated.Write(path);
                Console.WriteLine($"Wrote {path}.");
                return 0;
            }

            var check = FootprintBudgets.Read(path).Check(measured);
            Console.Write(check.Format());
            foreach (var comparison in check.Comparisons.Where(comparison => comparison.NotComparable is not null))
            {
                // GitHub Actions shows a line in this format as a warning on the run.
                Console.Error.WriteLine($"::warning::{comparison.Metric} was not compared. {comparison.NotComparable}");
            }

            return check.Passed ? 0 : 1;
        });
        return command;
    }

    /// <summary>These commands run inside containers that the measure command starts.</summary>
    private static Command CreateProbeCommand()
    {
        var environment = new Command("environment", "Prints the facts of this machine.");
        environment.SetAction(_ => Console.WriteLine(JsonSerializer.Serialize(EnvironmentFacts.ReadLocal(), BenchJson.Default.EnvironmentFacts)));

        var program = new Option<string>("--command") { Required = true };
        var runs = new Option<int>("--runs") { Required = true };
        var start = new Command("start", "Times servers that start in this process namespace.") { program, runs };
        start.SetAction((arguments, cancellationToken) =>
        {
            StartProbe.Run(arguments.GetValue(program)!, arguments.GetValue(runs), Console.Out, cancellationToken);
            return Task.CompletedTask;
        });

        var phase = new Option<MemoryPhase>("--phase") { Required = true };
        var options = new Option<string>("--options") { Required = true };
        var memory = new Command("memory", "Reads the memory of the server in this process namespace.") { phase, options };
        memory.SetAction(async (arguments, cancellationToken) =>
        {
            var rows = await MemoryProbe.RunAsync(
                arguments.GetValue(phase),
                JsonSerializer.Deserialize(arguments.GetValue(options)!, FootprintJson.Default.FootprintOptions)!,
                cancellationToken);
            Console.WriteLine(JsonSerializer.Serialize(rows, FootprintJson.Default.ListMemoryRow));
        });

        var fullBudgetOptions = new Option<string>("--options") { Required = true };
        var fullBudget = new Command("full-budget", "Keeps the memory budget of the server in this process namespace full.") { fullBudgetOptions };
        fullBudget.SetAction(async (arguments, cancellationToken) =>
        {
            var reading = await FullBudgetProbe.RunAsync(
                MemoryProbe.Host,
                MemoryProbe.AmqpPort,
                MemoryProbe.ServerProcessId,
                JsonSerializer.Deserialize(arguments.GetValue(fullBudgetOptions)!, FullBudgetJson.Default.FullBudgetOptions)!,
                cancellationToken);
            Console.WriteLine(JsonSerializer.Serialize(reading, FullBudgetJson.Default.FullBudgetReading));
        });

        return new Command("probe", "Used by the tool itself.") { environment, start, memory, fullBudget }.Hide();
    }

    private static Command Hide(this Command command)
    {
        command.Hidden = true;
        return command;
    }

    private static Option<int> CreateCount(string name, string description, int defaultValue)
    {
        var option = new Option<int>(name) { Description = description, DefaultValueFactory = _ => defaultValue };
        option.Validators.Add(result =>
        {
            if (result.GetValueOrDefault<int>() < 1)
            {
                result.AddError($"{name} must be at least 1.");
            }
        });
        return option;
    }

    private static Option<double> CreateSeconds(string name, string description, TimeSpan defaultValue)
    {
        var option = new Option<double>(name) { Description = description, DefaultValueFactory = _ => defaultValue.TotalSeconds };
        option.Validators.Add(result =>
        {
            if (result.GetValueOrDefault<double>() is < 0 or double.NaN)
            {
                result.AddError(string.Create(CultureInfo.InvariantCulture, $"{name} must not be negative."));
            }
        });
        return option;
    }
}

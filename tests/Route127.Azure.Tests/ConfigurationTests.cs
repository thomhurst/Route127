using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.Logging;
using Route127.Azure.Admin;
using Route127.Azure.Broker;

namespace Route127.Azure.Tests;

// Not parallel, because another server could take a port that a test expects to be free.
[NotInParallel]
public class ConfigurationTests
{
    // The source is before its target, and the unknown property gives a warning.
    private const string Json = """
        {
          // A comment
          "UserConfig": {
            "Namespaces": [{
              "Name": "my-namespace",
              "Queues": [
                {"Name": "source", "Properties": {"ForwardTo": "target", "MaxDeliveryCount": 7}},
                {"Name": "target"},
              ],
              "Topics": [{
                "Name": "topic",
                "Subscriptions": [
                  {"Name": "all", "Properties": {"ForwardTo": "source"}},
                  {"Name": "some", "Colour": "red", "Rules": [
                    {"Name": "a", "Properties": {"FilterType": "Correlation", "CorrelationFilter": {"Label": "red"}}},
                    {"Name": "b", "Properties": {"FilterType": "Sql", "SqlFilter": {"SqlExpression": "size > 10"}}},
                  ]},
                ],
              }],
            }],
            "Logging": {"Type": "File,Console"},
          },
        }
        """;

    [Test]
    public async Task Entities_exist_when_start_returns()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = Json });
        var entities = server.Broker.Namespace;

        await Assert.That(server.NamespaceName).IsEqualTo("my-namespace");
        await Assert.That(string.Join(',', entities.ListQueues(0, 10).Select(queue => queue.Name))).IsEqualTo("source,target");
        await Assert.That(entities.GetQueue("source")!.ForwardTo).IsEqualTo("target");
        await Assert.That(entities.GetQueue("source")!.MaxDeliveryCount).IsEqualTo(7);
        await Assert.That(entities.GetSubscription("topic", "all")!.ForwardTo).IsEqualTo("source");
        await Assert.That(string.Join(',', entities.ListRules("topic", "all", 0, 10).Select(rule => rule.Name))).IsEqualTo("$Default");
        await Assert.That(string.Join(',', entities.ListRules("topic", "some", 0, 10).Select(rule => rule.Name))).IsEqualTo("a,b");
    }

    [Test]
    public async Task The_full_example_of_the_documentation_loads_without_warnings()
    {
        const string Start = "### Full example";
        const string Fence = "```json\n";
        using var reader = new StreamReader(typeof(ConfigurationTests).Assembly.GetManifestResourceStream("configuration.md")!);
        var page = (await reader.ReadToEndAsync()).ReplaceLineEndings("\n");
        var section = page[page.IndexOf(Start, StringComparison.Ordinal)..];
        var example = section[(section.IndexOf(Fence, StringComparison.Ordinal) + Fence.Length)..];
        example = example[..example.IndexOf("```", StringComparison.Ordinal)];
        using var log = new RecordingLoggerFactory();

        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = example, LoggerFactory = log });
        var entities = server.Broker.Namespace;

        await Assert.That(string.Join('\n', log.Entries.Where(entry => entry.StartsWith("Warning", StringComparison.Ordinal)
            || entry.StartsWith("Error", StringComparison.Ordinal)))).IsEqualTo("");
        await Assert.That(string.Join(',', entities.ListQueues(0, 10).Select(queue => queue.Name))).IsEqualTo("failed,incoming,orders");
        await Assert.That(string.Join(',', entities.ListRules("events", "audit", 0, 10).Select(rule => rule.Name)))
            .IsEqualTo("large-orders,red-messages");
    }

    [Test]
    public async Task The_caller_gets_the_logging_setting_before_the_first_event()
    {
        using var log = new RecordingLoggerFactory();
        List<(ConfigFileLogging Logging, int Events)> calls = [];

        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions
        {
            ConfigJson = Json,
            LoggerFactory = log,
            LoggingConfigured = logging => calls.Add((logging, log.Entries.Count)),
        });

        await Assert.That(calls).IsEquivalentTo([(ConfigFileLogging.File | ConfigFileLogging.Console, 0)]);
        await Assert.That(log.Entries.Count).IsGreaterThan(0);
    }

    [Test]
    public async Task Only_entities_of_the_file_have_the_defaults_of_the_file()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = Json });
        var entities = server.Broker.Namespace;

        var configured = entities.GetQueue("target")!;
        await Assert.That(configured.MaxDeliveryCount).IsEqualTo(3);
        await Assert.That(configured.DefaultMessageTimeToLive).IsEqualTo(TimeSpan.FromHours(1));

        var created = entities.CreateQueue(new QueueDescription("created")).Value!;
        await Assert.That(created.MaxDeliveryCount).IsEqualTo(10);
        await Assert.That(created.DefaultMessageTimeToLive).IsEqualTo(TimeSpan.MaxValue);
    }

    [Test]
    public async Task Without_a_configuration_there_are_no_entities()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());

        await Assert.That(server.NamespaceName).IsEqualTo("sbemulatorns");
        await Assert.That(server.Broker.Namespace.ListQueues(0, 10)).IsEmpty();
        await Assert.That(server.Broker.Namespace.ListTopics(0, 10)).IsEmpty();
    }

    [Test]
    public async Task Invalid_text_throws_with_every_path_and_leaves_no_listener_open()
    {
        var (amqpPort, httpPort) = GetFreePorts();
        var options = new EmulatorServerOptions
        {
            AmqpPort = amqpPort,
            HttpPort = httpPort,
            ConfigJson = """
                {"UserConfig": {"Namespaces": [{"Name": "ns", "Queues": [
                  {"Name": "a", "Properties": {"LockDuration": "PT10M"}},
                  {"Name": "b", "Properties": {"RequiresSession": "yes", "MaxDeliveryCount": 0}}]}]}}
                """,
        };

        var exception = await Assert.That(async () => await EmulatorServer.StartAsync(options)).Throws<ConfigFileException>();

        await Assert.That(exception!.Message).IsEqualTo(string.Join(
            '\n',
            "Config.json is not valid:",
            "  $.UserConfig.Namespaces[0].Queues[1].Properties.RequiresSession: \"yes\" is not allowed. Use true or false.",
            "  $.UserConfig.Namespaces[0].Queues[0].Properties.LockDuration: \"PT10M\" is not allowed. Use a duration from PT5S to PT5M.",
            "  $.UserConfig.Namespaces[0].Queues[1].Properties.MaxDeliveryCount: 0 is not allowed. Use a whole number from 1 to 2147483647."));
        await Assert.That(exception.Errors.Count).IsEqualTo(3);
        await AssertRefusedAsync(amqpPort);
        await AssertRefusedAsync(httpPort);
    }

    // Only the broker knows this limit: https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-quotas
    [Test]
    public async Task A_limit_of_the_broker_gives_the_path_of_the_first_entity_over_it()
    {
        var subscriptions = string.Join(',', Enumerable.Range(0, 2_002).Select(i => $$"""{"Name": "s{{i}}"}"""));
        var options = new EmulatorServerOptions
        {
            ConfigJson = $$$"""{"UserConfig": {"Namespaces": [{"Name": "ns", "Topics": [{"Name": "t", "Subscriptions": [{{{subscriptions}}}]}]}]}}""",
        };

        var exception = await Assert.That(async () => await EmulatorServer.StartAsync(options)).Throws<ConfigFileException>();

        await Assert.That(exception!.Errors.Single().Path).IsEqualTo("$.UserConfig.Namespaces[0].Topics[0].Subscriptions[2000]");
        await Assert.That(exception.Errors.Single().Message).Contains("2000");
    }

    [Test]
    public async Task Memory_budget_comes_from_the_options_or_the_available_memory()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        await using var custom = await EmulatorServer.StartAsync(
            new EmulatorServerOptions { MemoryBudgetInBytes = 5 * 1024 * 1024, LoggerFactory = loggerFactory });
        await using var standard = await EmulatorServer.StartAsync(new EmulatorServerOptions { LoggerFactory = loggerFactory });

        var budget = ((Broker.Broker)standard.Broker).Memory.LimitInBytes;
        var available = GC.GetGCMemoryInfo().TotalAvailableMemoryBytes;
        await Assert.That(((Broker.Broker)custom.Broker).Memory.LimitInBytes).IsEqualTo(5 * 1024 * 1024);
        await Assert.That(budget / (double)available).IsBetween(0.399, 0.401);
        await Assert.That(loggerFactory.Entries.Count(entry => entry.EndsWith(
            "Messages can use 5 MB of memory, from the settings.", StringComparison.Ordinal))).IsEqualTo(1);
        await Assert.That(loggerFactory.Entries.Count(entry => entry.EndsWith(
            $"Messages can use {budget / (1024 * 1024)} MB of memory, from 40% of the available memory.", StringComparison.Ordinal))).IsEqualTo(1);
    }

    [Test]
    public async Task Memory_budget_must_be_positive() =>
        await Assert.That(async () => await EmulatorServer.StartAsync(new EmulatorServerOptions { MemoryBudgetInBytes = 0 }))
            .Throws<ArgumentOutOfRangeException>();

    [Test]
    public async Task Memory_is_trimmed_only_when_the_options_ask_for_it()
    {
        await using var standard = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        await using var trimming = await EmulatorServer.StartAsync(new EmulatorServerOptions { TrimMemory = true });

        await Assert.That(standard.Trimmer).IsNull();
        await Assert.That(((Broker.Broker)standard.Broker).Memory.Trimmer).IsNull();
        await Assert.That(trimming.Trimmer).IsNotNull();
        await Assert.That(((Broker.Broker)trimming.Broker).Memory.Trimmer).IsSameReferenceAs(trimming.Trimmer);
    }

    [Test]
    public async Task Warnings_are_logged_with_their_path()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = Json, LoggerFactory = loggerFactory });

        await Assert.That(loggerFactory.Entries.Where(entry => entry.StartsWith("Warning", StringComparison.Ordinal)).Single())
            .Contains("$.UserConfig.Namespaces[0].Topics[0].Subscriptions[1].Colour");
        await Assert.That(loggerFactory.Entries).Contains(
            "Information Created namespace my-namespace with 2 queues, 1 topics and 2 subscriptions from Config.json.");
    }

    [Test]
    public async Task A_file_with_a_byte_order_mark_is_read()
    {
        using var directory = new TemporaryDirectory();
        await File.WriteAllTextAsync(directory.ConfigPath, Json, new UTF8Encoding(encoderShouldEmitUTF8Identifier: true));

        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigPath = directory.ConfigPath });

        await Assert.That(server.Broker.Namespace.ListQueues(0, 10).Count).IsEqualTo(2);
    }

    [Test]
    public async Task An_invalid_file_gives_an_error_that_names_it()
    {
        using var directory = new TemporaryDirectory();
        await File.WriteAllTextAsync(directory.ConfigPath, "{");

        var exception = await StartWithFileAsync(directory.ConfigPath);

        await Assert.That(exception.Message).StartsWith($"Config.json is not valid: {directory.ConfigPath}\n  $: Invalid JSON at line 1, position 2.");
    }

    [Test]
    public async Task A_missing_file_gives_an_error_that_names_it()
    {
        using var directory = new TemporaryDirectory();

        var exception = await StartWithFileAsync(directory.ConfigPath);

        await Assert.That(exception.Message).IsEqualTo($"Config.json cannot be read: {directory.ConfigPath}\n  The file does not exist.");
    }

    // Docker creates a directory when the source of a bind mount does not exist.
    [Test]
    public async Task A_directory_in_place_of_the_file_gives_an_error_that_explains_it()
    {
        using var directory = new TemporaryDirectory();
        Directory.CreateDirectory(directory.ConfigPath);

        var exception = await StartWithFileAsync(directory.ConfigPath);

        await Assert.That(exception.Message).StartsWith($"Config.json cannot be read: {directory.ConfigPath}\n  It is a directory.");
    }

    [Test]
    public async Task A_path_that_is_not_valid_gives_an_error_that_explains_it()
    {
        var exception = await StartWithFileAsync("a\0b");

        await Assert.That(exception.Message).EndsWith("\n  The path is not valid.");
    }

    [Test]
    public async Task A_path_and_a_text_together_are_refused() =>
        await Assert.That(async () => await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigPath = "Config.json", ConfigJson = Json }))
            .Throws<ArgumentException>();

    private static async Task<ConfigFileException> StartWithFileAsync(string path) =>
        (await Assert.That(async () => await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigPath = path })).Throws<ConfigFileException>())!;

    private static async Task AssertRefusedAsync(int port)
    {
        using var client = new TcpClient(AddressFamily.InterNetwork);

        await Assert.That(async () => await client.ConnectAsync(IPAddress.Loopback, port)).Throws<SocketException>();
    }

    private static (int First, int Second) GetFreePorts()
    {
        using var first = new TcpListener(IPAddress.Loopback, 0);
        using var second = new TcpListener(IPAddress.Loopback, 0);
        first.Start();
        second.Start();

        return (((IPEndPoint)first.LocalEndpoint).Port, ((IPEndPoint)second.LocalEndpoint).Port);
    }

    private sealed class TemporaryDirectory : IDisposable
    {
        private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("route127-");

        public string ConfigPath => Path.Combine(_directory.FullName, "Config.json");

        public void Dispose() => _directory.Delete(recursive: true);
    }

    private sealed class RecordingLoggerFactory : ILoggerFactory, ILogger
    {
        public ConcurrentQueue<string> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => this;

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Enqueue($"{logLevel} {formatter(state, exception)}");

        public void Dispose()
        {
        }
    }
}

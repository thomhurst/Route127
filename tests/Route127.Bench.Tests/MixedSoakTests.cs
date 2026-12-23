using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text.Json.Nodes;
using Route127.Azure;
using Route127.Bench.Common;
using Route127.Bench.Load;
using Route127.Bench.Load.Mixed;

namespace Route127.Bench.Tests;

/// <summary>Short versions of the mixed soak run, against the real server in this process.</summary>
public class MixedSoakTests
{
    private static readonly string ConfigPath = Path.Combine(AppContext.BaseDirectory, "Soak.json");
    private static readonly ProcessReading SteadyMemory = new(1_000, 1_000, TimeSpan.Zero);

    private static readonly MixedSoakOptions Short = new()
    {
        Duration = TimeSpan.FromSeconds(6),
        Rate = 500,
        WarmUp = TimeSpan.Zero,
        Clients = 2,
        // Several for each quarter, also when the machine is busy.
        SampleInterval = TimeSpan.FromSeconds(0.2),
        SettleLimit = TimeSpan.FromSeconds(10),
    };

    [Test]
    [Timeout(120_000)]
    public async Task A_healthy_server_passes(CancellationToken cancellationToken)
    {
        var outcome = await RunAsync(Short, () => SteadyMemory, cancellationToken);

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(LoadRunTests.ValueOf(outcome, "messages")).IsGreaterThan(0);

        // Every part of the mix was used.
        await Assert.That(LoadRunTests.ValueOf(outcome, "locks-expired")).IsGreaterThan(0);
        await Assert.That(LoadRunTests.ValueOf(outcome, "dead-lettered")).IsGreaterThan(0);
        await Assert.That(LoadRunTests.ValueOf(outcome, "connections-opened")).IsGreaterThan(Short.Clients);
        foreach (var name in (string[])["connections-after", "amqp-sessions-after", "links-after", "messages-after", "counted-memory-after"])
        {
            await Assert.That(LoadRunTests.ValueOf(outcome, name)).IsEqualTo(0);
        }

        await Assert.That(outcome.MemorySamples![^1].ServerConnections!.Value).IsGreaterThanOrEqualTo(Short.Clients);
    }

    [Test]
    [Timeout(120_000)]
    public async Task A_run_without_a_rate_measures_the_peak_first(CancellationToken cancellationToken)
    {
        var options = Short with { Rate = null, Load = 0.1, WarmUp = TimeSpan.FromSeconds(1), PeakDuration = TimeSpan.FromSeconds(1) };

        var outcome = await RunAsync(options, () => SteadyMemory, cancellationToken);

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(LoadRunTests.ValueOf(outcome, "rate")).IsEqualTo(LoadRunTests.ValueOf(outcome, "peak") * 0.1).Within(0.001);
    }

    [Test]
    [Timeout(120_000)]
    public async Task A_server_that_grows_fails(CancellationToken cancellationToken)
    {
        var bytes = 1_000L;

        var outcome = await RunAsync(Short, () => SteadyMemory with { RssBytes = Interlocked.Add(ref bytes, 100) }, cancellationToken);

        await Assert.That(outcome.Failure!).StartsWith("the memory of the server changed by");
    }

    [Test]
    [Timeout(120_000)]
    public async Task A_server_that_keeps_something_fails(CancellationToken cancellationToken)
    {
        // The reader adds a connection to every reading after the first, as a leak would.
        var outcome = await RunAsync(
            Short with { SettleLimit = TimeSpan.FromSeconds(1) }, () => SteadyMemory, cancellationToken,
            (index, gauges) => index == 0 ? gauges : gauges with { Connections = gauges.Connections + 1 });

        await Assert.That(outcome.Failure!).StartsWith("the server did not return to its state before the run").And.Contains("now has 1 connections, 0 AMQP sessions");
    }

    [Test]
    [Timeout(120_000)]
    public async Task A_message_that_never_arrives_fails(CancellationToken cancellationToken)
    {
        // The last subscription refuses every message, so the run waits for them in vain.
        var config = JsonNode.Parse(await File.ReadAllTextAsync(ConfigPath, cancellationToken))!;
        config["UserConfig"]!["Namespaces"]![0]!["Topics"]![0]!["Subscriptions"]![SoakPlan.Subscriptions - 1]!["Rules"] = JsonNode.Parse(
            """[{ "Name": "nothing", "Properties": { "FilterType": "Sql", "SqlFilter": { "SqlExpression": "1 = 0" } } }]""");
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = config.ToJsonString() }, cancellationToken);
        await using var gauges = new MeterGaugeReader(server.Metrics.Meter, (_, value) => value);
        // Longer than the short lock, whose messages are not lost.
        var options = Short with { Duration = TimeSpan.FromSeconds(2), DrainLimit = SoakPlan.LockQueueLock + TimeSpan.FromSeconds(2) };

        var outcome = await new MixedSoak(ConnectionStringOf(server), options, gauges, () => SteadyMemory).RunAsync(cancellationToken);

        await Assert.That(outcome.Failure!).Contains("accepted messages were lost");
    }

    [Test]
    [Timeout(120_000)]
    public async Task The_state_of_a_session_is_removed_after_its_lock_was_lost(CancellationToken cancellationToken)
    {
        // The shortest lock, so that the test does not wait long.
        var config = JsonNode.Parse(await File.ReadAllTextAsync(ConfigPath, cancellationToken))!;
        var queue = config["UserConfig"]!["Namespaces"]![0]!["Queues"]!.AsArray().Single(item => (string)item!["Name"]! == SoakPlan.SessionQueue)!;
        queue["Properties"]!["LockDuration"] = "PT5S";
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = config.ToJsonString() }, cancellationToken);
        await using var gauges = new MeterGaugeReader(server.Metrics.Meter, (_, value) => value);
        // One block. More messages would bring another receiver to the session, which would remove the state.
        var options = Short with { Rate = 10, QuietPeriod = TimeSpan.FromSeconds(8) };
        var lost = new ConcurrentDictionary<string, bool>();

        // The first receiver of each session is too slow.
        var outcome = await new MixedSoak(ConnectionStringOf(server), options, gauges, () => SteadyMemory, async receiver =>
        {
            if (lost.TryAdd(receiver.SessionId, true))
            {
                while (!receiver.IsClosed)
                {
                    await Task.Delay(50, cancellationToken);
                }
            }
        }).RunAsync(cancellationToken);

        await Assert.That(lost).IsNotEmpty();
        await Assert.That(outcome.Failure).IsNull();
    }

    [Test]
    [Timeout(120_000)]
    public async Task Memory_that_cannot_be_read_fails(CancellationToken cancellationToken)
    {
        var outcome = await RunAsync(Short with { Duration = TimeSpan.FromSeconds(2) }, () => null, cancellationToken);

        await Assert.That(outcome.Failure).IsEqualTo("the memory of the server could not be read");
    }

    [Test]
    [Timeout(120_000)]
    public async Task An_operation_that_fails_ends_the_run(CancellationToken cancellationToken)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions(), cancellationToken);
        await using var gauges = new MeterGaugeReader(server.Metrics.Meter, (_, value) => value);

        var outcome = await new MixedSoak(ConnectionStringOf(server), Short, gauges, () => SteadyMemory).RunAsync(cancellationToken);

        await Assert.That(outcome.Failure!).StartsWith("An operation failed: ServiceBusException");
    }

    [Test]
    public async Task Memory_is_compared_between_the_second_and_the_last_quarter()
    {
        MemorySample[] samples =
        [
            .. new (double Seconds, long Bytes)[] { (0, 900), (24, 900), (25, 100), (50, 120), (60, 900), (75, 121), (100, 121), (101, 900) }
                .Select(item => new MemorySample(item.Seconds, 0, 0, item.Bytes, null)),
        ];

        var memory = SoakMemory.Create(samples, TimeSpan.FromSeconds(100))!;

        await Assert.That(memory.EarlyBytes).IsEqualTo(110);
        await Assert.That(memory.LateBytes).IsEqualTo(121);
        await Assert.That(memory.ChangePercent).IsEqualTo(10).Within(0.001);
        await Assert.That(SoakMemory.Create(samples[..5], TimeSpan.FromSeconds(100))).IsNull();
    }

    [Test]
    public async Task A_session_gets_100_messages_and_is_not_used_again()
    {
        var sessions = Enumerable.Range(0, 32_000).Select(index => (Index: index, Session: SoakPlan.SessionOf(index))).Where(item => item.Session is not null)
            .GroupBy(item => item.Session).ToArray();

        // The last sessions are not full.
        await Assert.That(sessions.Count(session => session.Count() == 100)).IsGreaterThanOrEqualTo(sessions.Length - 16);
        await Assert.That(sessions.Max(session => session.Count())).IsEqualTo(100);
    }

    [Test]
    [Arguments("--duration", "5")]
    [Arguments("--rate", "0")]
    [Arguments("--load", "0")]
    public async Task The_command_refuses_values_that_make_no_sense(string option, string value) =>
        await Assert.That(await Load.Program.Main(["mixed-soak", "--image", "unused", "--output", "unused.json", option, value])).IsEqualTo(1);

    private static async Task<LoadOutcome> RunAsync(
        MixedSoakOptions options, Func<ProcessReading?> readServer, CancellationToken cancellationToken, Func<int, ServerGauges, ServerGauges>? change = null)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigPath = ConfigPath }, cancellationToken);
        await using var gauges = new MeterGaugeReader(server.Metrics.Meter, change ?? ((_, value) => value));
        return await new MixedSoak(ConnectionStringOf(server), options, gauges, readServer).RunAsync(cancellationToken);
    }

    private static string ConnectionStringOf(EmulatorServer server) =>
        $"Endpoint=sb://127.0.0.1:{server.AmqpPort};SharedAccessKeyName=bench;SharedAccessKey=bench;UseDevelopmentEmulator=true";

    /// <summary>Reads the gauges of a server in this process.</summary>
    private sealed class MeterGaugeReader : IServerGaugeReader
    {
        private readonly Dictionary<string, long> _totals = [];
        private readonly MeterListener _listener = new();
        private readonly Func<int, ServerGauges, ServerGauges> _change;
        private int _readings;

        public MeterGaugeReader(Meter meter, Func<int, ServerGauges, ServerGauges> change)
        {
            _change = change;
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter, meter) && ServerGauges.Instruments.Contains(instrument.Name))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<long>((instrument, value, _, _) => _totals[instrument.Name] = _totals.GetValueOrDefault(instrument.Name) + value);
            _listener.Start();
        }

        public async Task<ServerGauges> ReadAsync(CancellationToken cancellationToken)
        {
            // The run reads again and again while it waits.
            await Task.Delay(20, cancellationToken);
            _totals.Clear();
            // A server without entities has no message counts.
            _totals["route127.entity.messages"] = 0;
            _listener.RecordObservableInstruments();
            return _change(_readings++, ServerGauges.Create(_totals));
        }

        public ValueTask DisposeAsync()
        {
            _listener.Dispose();
            return ValueTask.CompletedTask;
        }
    }
}

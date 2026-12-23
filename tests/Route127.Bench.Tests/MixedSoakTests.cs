using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text.Json.Nodes;
using Azure.Messaging.ServiceBus;
using Route127.Azure;
using Route127.Bench.Common;
using Route127.Bench.Load;
using Route127.Bench.Load.Mixed;

namespace Route127.Bench.Tests;

/// <summary>Short versions of the mixed soak run, against the real server in this process.</summary>
/// <remarks>
/// The times of the measurement are those of a <see cref="StepClock"/>, which moves only after enough messages have finished.
/// The amount of work in a run therefore does not depend on the speed of the machine.
/// </remarks>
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
        SampleInterval = TimeSpan.FromSeconds(0.2),
        // Counted in looks of 50 ms, and only a server that keeps something reaches it.
        SettleLimit = TimeSpan.FromMinutes(5),
    };

    [Test]
    [Timeout(120_000)]
    public async Task A_healthy_server_passes(CancellationToken cancellationToken)
    {
        // Enough for every part of the mix, and until every client has connected and one has come and gone.
        var outcome = await RunAsync(
            Short, () => SteadyMemory, cancellationToken, messagesPerStep: 50,
            mayStep: (soak, gauges) => soak.ConnectionsOpened > Short.Clients && gauges.Connections >= Short.Clients);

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
        // At least 100 messages finish in the 0.05 seconds, so the rate is far above the lowest one that the run uses.
        var options = Short with { Rate = null, Load = 0.1, WarmUp = TimeSpan.FromSeconds(0.05), PeakDuration = TimeSpan.FromSeconds(0.05) };

        var outcome = await RunAsync(options, () => SteadyMemory, cancellationToken, messagesPerStep: 100);

        await Assert.That(outcome.Failure).IsNull();
        await Assert.That(LoadRunTests.ValueOf(outcome, "peak")).IsGreaterThanOrEqualTo(2_000);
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
            Short, () => SteadyMemory, cancellationToken,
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

        var outcome = await RunAsync(server, options, gauges, () => SteadyMemory, cancellationToken);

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
        // One block, because the next one is more than a quarter of an hour later. More messages would bring another receiver to
        // the session, which would remove the state. Without a quiet period, the run itself must wait for the slow receivers.
        var options = Short with { Rate = 0.1, QuietPeriod = TimeSpan.Zero };
        var lost = new ConcurrentDictionary<string, bool>();

        // The first receiver of each session is too slow.
        var outcome = await RunAsync(server, options, gauges, () => SteadyMemory, cancellationToken, messagesPerStep: 0,
            mayStep: (soak, _) => soak.Finished > 0 && !lost.IsEmpty, beforeLeavingSession: async receiver =>
        {
            if (lost.TryAdd(receiver.SessionId, true))
            {
                while (!receiver.IsClosed)
                {
                    await Task.Delay(50, cancellationToken);
                }
            }
        });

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

        var outcome = await RunAsync(server, Short, gauges, () => SteadyMemory, cancellationToken);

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
        MixedSoakOptions options, Func<ProcessReading?> readServer, CancellationToken cancellationToken, Func<int, ServerGauges, ServerGauges>? change = null,
        int messagesPerStep = 1, Func<MixedSoak, ServerGauges, bool>? mayStep = null)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigPath = ConfigPath }, cancellationToken);
        await using var gauges = new MeterGaugeReader(server.Metrics.Meter, change ?? ((_, value) => value));
        return await RunAsync(server, options, gauges, readServer, cancellationToken, messagesPerStep, mayStep);
    }

    /// <param name="messagesPerStep">How many messages must finish before each step of the measurement ends.</param>
    /// <param name="mayStep">What else must be true before a step of the measurement ends.</param>
    private static async Task<LoadOutcome> RunAsync(
        EmulatorServer server, MixedSoakOptions options, MeterGaugeReader gauges, Func<ProcessReading?> readServer, CancellationToken cancellationToken,
        int messagesPerStep = 1, Func<MixedSoak, ServerGauges, bool>? mayStep = null, Func<ServiceBusSessionReceiver, Task>? beforeLeavingSession = null)
    {
        var measured = options.WarmUp + (options.Rate is null ? options.PeakDuration : TimeSpan.Zero) + options.Duration;
        MixedSoak? soak = null;
        var clock = new StepClock((elapsed, step) =>
        {
            if (elapsed >= measured)
            {
                // The run waits for the server to return to its state. The limit passes soon when it has done so, and only after
                // many looks when it has not.
                return () => gauges.Read() == gauges.First ? options.SettleLimit : step;
            }

            // Counted from the start of the wait, so that the messages finish in the time that the run measures.
            var enough = soak!.Finished + messagesPerStep;
            return () => soak.Finished >= enough && mayStep?.Invoke(soak, gauges.Read()) != false ? step : null;
        });
        soak = new MixedSoak(ConnectionStringOf(server), options, gauges, readServer, beforeLeavingSession, clock);
        return await soak.RunAsync(cancellationToken);
    }

    private static string ConnectionStringOf(EmulatorServer server) =>
        $"Endpoint=sb://127.0.0.1:{server.AmqpPort};SharedAccessKeyName=bench;SharedAccessKey=bench;UseDevelopmentEmulator=true";

    /// <summary>
    /// A clock that stands still until somebody waits on it. It then asks again and again how far it may move, and ends the wait
    /// when it has moved. Only one task may wait at a time.
    /// </summary>
    /// <param name="startWait">
    /// Gets the time since the start and the length of a wait that starts. Returns what the clock asks. Null means not yet.
    /// </param>
    private sealed class StepClock(Func<TimeSpan, TimeSpan, Func<TimeSpan?>> startWait) : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Interlocked.Read(ref _ticks);

        public override DateTimeOffset GetUtcNow() => DateTimeOffset.UnixEpoch.AddTicks(GetTimestamp());

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            new StepTimer(this, callback, state, startWait(TimeSpan.FromTicks(GetTimestamp()), dueTime));

        private sealed class StepTimer : ITimer
        {
            private readonly CancellationTokenSource _stop = new();

            public StepTimer(StepClock clock, TimerCallback callback, object? state, Func<TimeSpan?> ask) =>
                _ = Task.Run(() => RunAsync(clock, callback, state, ask, _stop.Token));

            public bool Change(TimeSpan dueTime, TimeSpan period) => throw new NotSupportedException();

            public void Dispose() => _stop.Cancel();

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }

            private static async Task RunAsync(StepClock clock, TimerCallback callback, object? state, Func<TimeSpan?> ask, CancellationToken stop)
            {
                while (!stop.IsCancellationRequested)
                {
                    // Real time, so that the server and the clients can work.
                    await Task.Delay(10, stop).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                    if (!stop.IsCancellationRequested && ask() is { } move)
                    {
                        Interlocked.Add(ref clock._ticks, move.Ticks);
                        callback(state);
                        return;
                    }
                }
            }
        }
    }

    /// <summary>Reads the gauges of a server in this process. The run and its clock take turns, so no two threads read at a time.</summary>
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

        /// <summary>The first values that the run got, without the change.</summary>
        public ServerGauges? First { get; private set; }

        public Task<ServerGauges> ReadAsync(CancellationToken cancellationToken)
        {
            var gauges = Read();
            First ??= gauges;
            return Task.FromResult(_change(_readings++, gauges));
        }

        /// <summary>The values without the change.</summary>
        public ServerGauges Read()
        {
            _totals.Clear();
            // A server without entities has no message counts.
            _totals["route127.entity.messages"] = 0;
            _listener.RecordObservableInstruments();
            return ServerGauges.Create(_totals);
        }

        public ValueTask DisposeAsync()
        {
            _listener.Dispose();
            return ValueTask.CompletedTask;
        }
    }
}

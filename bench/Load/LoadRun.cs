using System.Diagnostics;
using System.Globalization;
using Route127.Bench.Common;

namespace Route127.Bench.Load;

/// <summary>The numbers of one run. <paramref name="Failure"/> is null when every message arrived exactly once.</summary>
internal sealed record LoadOutcome(string? Failure, IReadOnlyList<Metric> Metrics, IReadOnlyList<MemorySample>? MemorySamples);

/// <summary>
/// Sends messages through a target, receives them again, and measures one side. Every run receives what it sends, also
/// when it measures only sending: that is how it knows that no message was lost, and it keeps the server from filling up.
/// </summary>
internal sealed class LoadRun
{
    /// <summary>
    /// How many accepted messages may wait in the server. This limit keeps the memory of a small server under control
    /// when sending is faster than receiving.
    /// </summary>
    private const int WaitingBytes = 64 * 1_024 * 1_024;
    private const int WaitingMessages = 1_000;

    /// <summary>How often the run looks whether it can go on.</summary>
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(10);

    private readonly ILoadTarget _target;
    private readonly LoadOptions _options;
    private readonly Preset _preset;
    private readonly TimeProvider _time;
    private readonly Func<long, CancellationToken, ValueTask> _wait;
    private readonly Func<ProcessReading?> _readServer;
    private readonly DeliveryTracker _tracker;
    private readonly MessageBody _body;
    private readonly LatencyHistogram _latency = new();
    private readonly SemaphoreSlim _waiting;
    private readonly int _batch;
    private readonly TaskCompletionSource _enough = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private long _nextSequence;
    private long _foreign;
    private long _counted;
    private long _underWaySum;
    private long _measureFrom = long.MaxValue;
    private long _measureUntil = long.MaxValue;
    private long _lastCounted = long.MinValue;
    private Exception? _error;
    private volatile bool _isDraining;

    /// <param name="wait">Waits until a timestamp of <paramref name="time"/>, for the open loop.</param>
    /// <param name="readServer">Reads the server process. Returns null when the tool cannot see it.</param>
    public LoadRun(
        ILoadTarget target,
        LoadOptions options,
        TimeProvider time,
        Func<long, CancellationToken, ValueTask> wait,
        Func<ProcessReading?> readServer)
    {
        _target = target;
        _options = options;
        _preset = Load.Preset.All.Single(preset => preset.Name == options.Preset);
        _time = time;
        _wait = wait;
        _readServer = readServer;
        _tracker = new DeliveryTracker(_preset.Destinations);
        _body = new MessageBody(options.MessageBytes);
        _batch = _preset.BatchSizeFor(options.MessageBytes);

        var waitingMessages = Math.Min(WaitingMessages, WaitingBytes / options.MessageBytes / _preset.Destinations);
        _waiting = new SemaphoreSlim(Math.Max(options.Clients * options.InFlight * 2, waitingMessages / _batch));
    }

    /// <summary>Whether every send has finished, and the run only waits for the messages that have not arrived.</summary>
    public bool IsDraining => _isDraining;

    /// <summary>The number of messages that were sent and have not arrived everywhere.</summary>
    public int UnderWay => _tracker.UnderWay;

    /// <exception cref="UnsupportedTargetException">The first operation failed because the target lacks a feature or an entity.</exception>
    public async Task<LoadOutcome> RunAsync(CancellationToken cancellationToken)
    {
        using var abort = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using var stopSending = CancellationTokenSource.CreateLinkedTokenSource(abort.Token);
        using var stopReceiving = CancellationTokenSource.CreateLinkedTokenSource(abort.Token);
        var connections = new List<ILoadConnection>();
        var entity = _options.Entity;
        try
        {
            for (var client = 0; client < _options.Clients; client++)
            {
                connections.Add(await _target.ConnectAsync(cancellationToken));
            }

            Task Guard(Task task) => AbortOnErrorAsync(task, abort);

            if (_options.Held > 0)
            {
                entity = LoadOptions.HeldEntity;
                await Guard(HoldMessagesAsync(abort.Token));
                abort.Token.ThrowIfCancellationRequested();
                entity = _options.Entity;
            }

            var receivers = StartReceivers(connections, stopReceiving.Token).Select(Guard).ToArray();
            var measurement = await MeasureAsync(connections, stopSending, Guard, abort.Token);
            _isDraining = true;
            var drained = await DrainAsync(abort.Token);
            await stopReceiving.CancelAsync();
            await Task.WhenAll(receivers);
            abort.Token.ThrowIfCancellationRequested();

            return new LoadOutcome(FindFailure(drained), CreateMetrics(measurement), measurement.Samples);
        }
        catch (OperationCanceledException) when (_error is not null && !cancellationToken.IsCancellationRequested)
        {
            return _tracker.Received == 0 && _target.IsUnsupported(_error)
                ? throw new UnsupportedTargetException(
                    $"The target cannot run the preset {_preset.Name} on {entity}. Its first operation failed: {_error.Message}", _error)
                : new LoadOutcome($"An operation failed: {_error.GetType().Name}: {_error.Message}", [], null);
        }
        finally
        {
            await abort.CancelAsync();
            foreach (var connection in connections)
            {
                await connection.DisposeAsync();
            }
        }
    }

    /// <summary>Fills the queue that nobody receives from, before anything is measured.</summary>
    private async Task HoldMessagesAsync(CancellationToken cancellationToken)
    {
        // A connection of the raw client can send to one queue only.
        await using var connection = await _target.ConnectAsync(cancellationToken);
        await Parallel.ForEachAsync(
            Enumerable.Range(0, _options.Held),
            new ParallelOptions { MaxDegreeOfParallelism = 64, CancellationToken = cancellationToken },
            async (index, token) => await connection.SendAsync(LoadOptions.HeldEntity, [new LoadMessage(_body.Create(index), null)], token));
    }

    private async Task AbortOnErrorAsync(Task task, CancellationTokenSource abort)
    {
        try
        {
            await task;
        }
        catch (OperationCanceledException) when (abort.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            Interlocked.CompareExchange(ref _error, exception, null);
            if (!abort.IsCancellationRequested)
            {
                // An operation can end after the run, when the source is cancelled and disposed.
                await abort.CancelAsync();
            }
        }
    }

    private IEnumerable<Task> StartReceivers(List<ILoadConnection> connections, CancellationToken cancellationToken) =>
        from client in Enumerable.Range(0, connections.Count)
        let connection = connections[client]
        from destination in Enumerable.Range(0, _preset.Destinations)
        let subscription = _preset.Subscriptions == 0 ? null : Load.Preset.SubscriptionName(destination)
        let request = new ReceiveRequest(_options.EntityOf(client), subscription, _preset.Receive, _options.InFlight)
        select Task.Run(() => connection.ReceiveAsync(request, body => OnReceived(body, destination), cancellationToken), cancellationToken);

    private void OnReceived(ReadOnlyMemory<byte> body, int destination)
    {
        if (!_body.TryReadSequence(body.Span, out var sequence))
        {
            Interlocked.Increment(ref _foreign);
            return;
        }

        if (_tracker.Arrived(sequence, destination) is not { } operation)
        {
            return;
        }

        if (_preset.Measured == MeasuredSide.Receive)
        {
            Count(operation.Intended, 1);
        }

        if (operation.CompleteMessage())
        {
            _waiting.Release();
        }
    }

    /// <summary>
    /// Counts finished messages of the measured side. A closed loop counts what finishes during the measurement. An open
    /// loop counts what was meant to start during it, also when that finishes much later, because leaving out the slow
    /// ones would hide a stall.
    /// </summary>
    private void Count(long intended, int messages)
    {
        var now = _time.GetTimestamp();
        var moment = _options.Mode == LoadMode.Latency ? intended : now;
        if (moment < Volatile.Read(ref _measureFrom) || moment >= Volatile.Read(ref _measureUntil))
        {
            return;
        }

        if (_options.Mode == LoadMode.Latency)
        {
            _latency.Record(_time.GetElapsedTime(intended, now));
            RaiseLastCounted(now);
        }

        Interlocked.Add(ref _underWaySum, (long)_tracker.UnderWay * messages);
        if (Interlocked.Add(ref _counted, messages) >= _options.Messages)
        {
            _enough.TrySetResult();
        }
    }

    private void RaiseLastCounted(long timestamp)
    {
        var last = Volatile.Read(ref _lastCounted);
        while (timestamp > last)
        {
            var seen = Interlocked.CompareExchange(ref _lastCounted, timestamp, last);
            if (seen == last)
            {
                return;
            }

            last = seen;
        }
    }

    private async Task<Measurement> MeasureAsync(
        List<ILoadConnection> connections,
        CancellationTokenSource stopSending,
        Func<Task, Task> guard,
        CancellationToken cancellationToken)
    {
        var start = _time.GetTimestamp();
        var measureFrom = start + ToTimestamps(_options.WarmUp);
        var measureUntil = _options.Messages is null ? measureFrom + ToTimestamps(_options.Duration) : long.MaxValue;

        OpenLoop? openLoop = null;
        Task sending;
        if (_options.Mode == LoadMode.Latency)
        {
            // The intended times decide what counts, so they can be set before the start.
            Volatile.Write(ref _measureFrom, measureFrom);
            Volatile.Write(ref _measureUntil, measureUntil);
            openLoop = new OpenLoop(_time, _options.Clients * _options.InFlight, _waiting.WaitAsync, _wait);
            sending = guard(openLoop.RunAsync(
                start,
                measureFrom,
                measureUntil,
                _options.Rate / _batch,
                intended => guard(SendAsync(connections, client: null, intended, cancellationToken)),
                stopSending.Token,
                cancellationToken));
        }
        else
        {
            sending = Task.WhenAll(connections.SelectMany((_, client) => Enumerable
                .Range(0, _options.InFlight)
                .Select(_ => guard(SendInLoopAsync(connections, client, stopSending.Token, cancellationToken)))));
        }

        await Task.Delay(_options.WarmUp, _time, cancellationToken);
        var from = _time.GetTimestamp();
        var toolCpu = Environment.CpuUsage.TotalTime;
        var serverCpu = _readServer()?.CpuTime;
        if (openLoop is null)
        {
            Volatile.Write(ref _measureFrom, from);
        }

        using var stopSampling = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var sampleInterval = _options.SampleInterval ?? (_options.Mode == LoadMode.Soak ? TimeSpan.FromSeconds(10) : null);
        var sampling = sampleInterval is { } interval ? SampleAsync(from, interval, stopSampling.Token) : null;

        if (_options.Messages is null)
        {
            await Task.Delay(_options.Duration, _time, cancellationToken);
        }
        else
        {
            // When this gives up, too few messages are counted, and FindFailure reports it.
            await WaitForProgressAsync(() => _enough.Task.IsCompleted, cancellationToken);
        }

        var until = _time.GetTimestamp();
        if (openLoop is null)
        {
            Volatile.Write(ref _measureUntil, until);
        }

        toolCpu = Environment.CpuUsage.TotalTime - toolCpu;
        serverCpu = _readServer()?.CpuTime - serverCpu;
        await stopSampling.CancelAsync();
        var samples = sampling is null ? null : await sampling;

        if (openLoop is null || _options.Messages is not null)
        {
            // An open loop with a duration ends by itself, and must still send what it is late with.
            await stopSending.CancelAsync();
        }

        var sendLimit = new ProgressLimit(_time, _options.DrainLimit + _options.Duration);
        while (!sending.IsCompleted)
        {
            await Task.Delay(PollInterval, _time, cancellationToken);
            if (sendLimit.HasPassed() && !sending.IsCompleted)
            {
                await guard(Task.FromException(new TimeoutException("The sends did not finish after the end of the measurement.")));
                break;
            }
        }

        cancellationToken.ThrowIfCancellationRequested();
        return new Measurement(from, until, toolCpu, serverCpu, openLoop?.Late, samples);
    }

    private long ToTimestamps(TimeSpan duration) => (long)(duration.TotalSeconds * _time.TimestampFrequency);

    private async Task SendInLoopAsync(List<ILoadConnection> connections, int client, CancellationToken stop, CancellationToken cancellationToken)
    {
        while (!stop.IsCancellationRequested)
        {
            try
            {
                await _waiting.WaitAsync(stop);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                // The measurement ended while the server was full.
                return;
            }

            await SendAsync(connections, client, _time.GetTimestamp(), cancellationToken);
        }
    }

    /// <summary>Sends one operation. The caller has a place in <see cref="_waiting"/> for it.</summary>
    /// <param name="client">The number of the client that sends. Null lets the clients take turns.</param>
    private async Task SendAsync(List<ILoadConnection> connections, int? client, long intended, CancellationToken cancellationToken)
    {
        var operation = new SendOperation(intended, _batch);
        var first = Interlocked.Add(ref _nextSequence, _batch) - _batch;
        var messages = new LoadMessage[_batch];
        for (var index = 0; index < _batch; index++)
        {
            var sequence = first + index;
            _tracker.Sending(sequence, operation);
            messages[index] = new LoadMessage(_body.Create(sequence), SessionOf(sequence));
        }

        var sender = client ?? (int)(first / _batch % connections.Count);
        await connections[sender].SendAsync(_options.EntityOf(sender), messages, cancellationToken);
        for (var index = 0; index < _batch; index++)
        {
            _tracker.Accepted(first + index);
        }

        if (_preset.Measured == MeasuredSide.Send)
        {
            Count(intended, _batch);
        }
    }

    /// <summary>Uses as many sessions as the processors can hold at the same time.</summary>
    private string? SessionOf(long sequence) => _preset.Receive == ReceiveStyle.SessionProcessor
        ? $"session-{(sequence % (_options.Clients * _options.InFlight)).ToString(CultureInfo.InvariantCulture)}"
        : null;

    /// <summary>
    /// Waits until every message has arrived, and then a little longer for duplicates. Returns false when messages are
    /// missing.
    /// </summary>
    private async Task<bool> DrainAsync(CancellationToken cancellationToken)
    {
        if (!await WaitForProgressAsync(() => _tracker.UnderWay == 0, cancellationToken))
        {
            return false;
        }

        await Task.Delay(_options.QuietPeriod, _time, cancellationToken);
        return true;
    }

    /// <summary>
    /// Returns false when messages are under way, none has arrived for the time limit, and the condition is still not met.
    /// Time without messages under way does not count, because a slow open loop has long pauses between its sends.
    /// </summary>
    private async Task<bool> WaitForProgressAsync(Func<bool> condition, CancellationToken cancellationToken)
    {
        var limit = new ProgressLimit(_time, _options.DrainLimit);
        var received = _tracker.Received;
        while (!condition())
        {
            await Task.Delay(PollInterval, _time, cancellationToken);
            if (_tracker.Received != received || _tracker.UnderWay == 0)
            {
                received = _tracker.Received;
                limit.Restart();
            }
            else if (limit.HasPassed())
            {
                return false;
            }
        }

        return true;
    }

    private string? FindFailure(bool drained)
    {
        var counted = Interlocked.Read(ref _counted);
        string?[] problems =
        [
            counted == 0 ? "no message was measured"
                : counted < _options.Messages ? string.Create(CultureInfo.InvariantCulture, $"only {counted} of {_options.Messages} requested messages were measured")
                : null,
            drained ? null : string.Create(CultureInfo.InvariantCulture, $"{_tracker.UnderWay} of {Interlocked.Read(ref _nextSequence)} accepted messages were lost"),
            _tracker.Duplicates == 0 ? null : string.Create(CultureInfo.InvariantCulture, $"{_tracker.Duplicates} messages were received more than once"),
        ];
        var found = problems.OfType<string>().ToArray();
        return found.Length == 0 ? null : string.Join(", ", found);
    }

    private async Task<List<MemorySample>> SampleAsync(long from, TimeSpan interval, CancellationToken cancellationToken)
    {
        var samples = new List<MemorySample>();
        using var timer = new PeriodicTimer(interval, _time);
        using var tool = Process.GetCurrentProcess();
        try
        {
            do
            {
                tool.Refresh();
                var server = _readServer();
                // The time and the count belong together, so nothing slow is between them.
                var now = _time.GetUtcNow();
                var counted = Interlocked.Read(ref _counted);
                samples.Add(new MemorySample(
                    _time.GetElapsedTime(from).TotalSeconds,
                    counted,
                    tool.WorkingSet64,
                    server?.RssBytes,
                    server?.CgroupBytes,
                    UnixSeconds: (now - DateTimeOffset.UnixEpoch).TotalSeconds));
            }
            while (await timer.WaitForNextTickAsync(cancellationToken));
        }
        catch (OperationCanceledException)
        {
            // The end of the measurement.
        }

        return samples;
    }

    private List<Metric> CreateMetrics(Measurement measurement)
    {
        var counted = Interlocked.Read(ref _counted);
        var seconds = _time.GetElapsedTime(measurement.From, measurement.Until).TotalSeconds;

        // An open loop also counts what finishes after the end, so its throughput covers the time until the last of them.
        // Without that time, a server that falls behind would seem to keep up with the rate.
        var countedSeconds = _time.GetElapsedTime(Volatile.Read(ref _measureFrom), Math.Max(measurement.Until, Volatile.Read(ref _lastCounted))).TotalSeconds;
        var unknownServer = _target.ContainsServer
            ? "The server runs in the process of the tool, so the values of the tool include it."
            : "The tool cannot see the server process.";
        var metrics = new List<Metric>
        {
            new("throughput", "messages/s", counted / countedSeconds, _options.Mode == LoadMode.Latency ? Better.Neither : Better.Higher,
                _options.Mode == LoadMode.Latency ? "What was measured at the fixed rate, not what the server can reach." : null),
            new("messages", "messages", counted, Better.Neither),
            new("tool-cpu", "CPUs", measurement.ToolCpu.TotalSeconds / seconds, Better.Neither,
                _target.ContainsServer ? "Includes the server, which runs in the process of the tool." : null),
            new("server-cpu", "CPUs", measurement.ServerCpu?.TotalSeconds / seconds,
                // At a fixed rate, less is better. In a closed loop, a faster server uses more.
                _options.Mode == LoadMode.Latency ? Better.Lower : Better.Neither,
                measurement.ServerCpu is null ? unknownServer : null),
        };

        if (_options.Mode == LoadMode.Latency)
        {
            foreach (var percentile in new[] { 50, 90, 99, 99.9 })
            {
                metrics.Add(new Metric(
                    string.Create(CultureInfo.InvariantCulture, $"latency-p{percentile}"), "us", ToMicroseconds(percentile), Better.Lower));
            }

            metrics.Add(new Metric("latency-max", "us", _latency.Count == 0 ? null : _latency.Max.TotalMicroseconds, Better.Lower));
            metrics.Add(new Metric("late-sends", "sends", measurement.Late, Better.Neither, $"Sends that started more than {OpenLoop.LateAfter.TotalMilliseconds} ms after their intended time."));
        }
        else if (_preset.Measured == MeasuredSide.Receive)
        {
            metrics.Add(new Metric(
                "messages-under-way", "messages", counted == 0 ? null : (double)_underWaySum / counted, Better.Neither,
                "The mean number sent and not yet received. Near zero, the senders are the slow part and the result measures them."));
        }

        if (_options.Mode == LoadMode.Soak && measurement.Samples is { Count: > 0 } samples)
        {
            AddMemory(metrics, "server-rss", samples, sample => sample.ServerRssBytes, unknownServer);
            AddMemory(metrics, "server-cgroup", samples, sample => sample.ServerCgroupBytes, unknownServer);
        }

        if (Interlocked.Read(ref _foreign) is > 0 and var foreign)
        {
            metrics.Add(new Metric("foreign-messages", "messages", foreign, Better.Neither, "Messages from another run that were still in the entity. They were removed."));
        }

        return metrics;
    }

    private double? ToMicroseconds(double percentile) => _latency.Count == 0 ? null : _latency.Percentile(percentile).TotalMicroseconds;

    private static void AddMemory(List<Metric> metrics, string name, IReadOnlyList<MemorySample> samples, Func<MemorySample, long?> read, string unknownServer)
    {
        var note = read(samples[0]) is null ? unknownServer : null;
        metrics.Add(new Metric($"{name}-first", "bytes", read(samples[0]), Better.Lower, note));
        metrics.Add(new Metric($"{name}-last", "bytes", read(samples[^1]), Better.Lower, note));
        metrics.Add(new Metric($"{name}-max", "bytes", samples.Max(read), Better.Lower, note));
    }

    private sealed record Measurement(
        long From,
        long Until,
        TimeSpan ToolCpu,
        TimeSpan? ServerCpu,
        long? Late,
        List<MemorySample>? Samples);
}

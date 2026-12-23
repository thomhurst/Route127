using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Threading.Channels;
using Azure.Messaging.ServiceBus;
using Route127.Bench.Common;

namespace Route127.Bench.Load.Mixed;

/// <summary>
/// Uses queues, a topic, sessions, dead-lettering and locks that expire at the same time, through the .NET SDK, while clients
/// come and go. Then it checks that no message was lost or arrived twice without a reason, that memory levelled off, and that
/// the server kept nothing.
/// </summary>
internal sealed class MixedSoak
{
    /// <summary>Senders that keep their connection.</summary>
    private const int SteadySenders = 12;

    /// <summary>Senders that open a new connection for each block, and also receive on it.</summary>
    private const int ChurningSenders = 4;

    /// <summary>
    /// Blocks whose messages can wait in the server. Messages whose lock is left to expire do not count, because they wait for
    /// a long time.
    /// </summary>
    private const int BlocksUnderWay = 40;

    private const int BatchSize = 25;
    private const int SessionReceivers = 32;
    private const int ChurnReceives = 3;
    private static readonly TimeSpan SessionIdle = TimeSpan.FromMilliseconds(250);
    private static readonly TimeSpan LateBy = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan ReceiveWait = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan ChurnReceiveWait = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan GaugeInterval = TimeSpan.FromMilliseconds(50);

    private readonly string _connectionString;
    private readonly MixedSoakOptions _options;
    private readonly IServerGaugeReader _gauges;
    private readonly Func<ProcessReading?> _readServer;
    private readonly Func<ServiceBusSessionReceiver, Task>? _beforeLeavingSession;
    private readonly TimeProvider _time;
    private readonly SoakTracker _tracker = new(TimeProvider.System);
    private readonly SoakPacer _pacer = new(TimeProvider.System);
    private readonly MessageBody _body;
    private readonly SemaphoreSlim _blocks = new(BlocksUnderWay);
    private readonly ConcurrentDictionary<long, SendOperation> _operations = new();
    private long _nextBlock;
    private long _connectionsOpened;
    private long _foreign;
    private int _unanswered;
    private int _statesToRemove;
    private Exception? _error;

    // Only the measurement adds to it.
    private readonly List<MemorySample> _samples = [];

    /// <param name="connectionString">The server.</param>
    /// <param name="options">The options.</param>
    /// <param name="gauges">Reads the gauges of the server.</param>
    /// <param name="readServer">Reads the memory and the CPU time of the server.</param>
    /// <param name="beforeLeavingSession">Runs before the state of a session is removed, so that a test can be too slow.</param>
    /// <param name="time">
    /// The clock of the measurement and of <see cref="MixedSoakOptions.SettleLimit"/>. The messages always use the real one.
    /// </param>
    public MixedSoak(
        string connectionString, MixedSoakOptions options, IServerGaugeReader gauges, Func<ProcessReading?> readServer,
        Func<ServiceBusSessionReceiver, Task>? beforeLeavingSession = null, TimeProvider? time = null)
    {
        _time = time ?? TimeProvider.System;
        _beforeLeavingSession = beforeLeavingSession;
        _connectionString = connectionString;
        _options = options;
        _gauges = gauges;
        _readServer = readServer;
        _body = new MessageBody(options.MessageBytes);
    }

    /// <summary>Messages that were settled everywhere until now.</summary>
    public long Finished => _tracker.Finished;

    /// <summary>Connections that the clients opened until now.</summary>
    public long ConnectionsOpened => Interlocked.Read(ref _connectionsOpened);

    public async Task<LoadOutcome> RunAsync(CancellationToken cancellationToken)
    {
        // Something that has checked whether the server is ready can still be connected.
        var (isIdle, before) = await WaitForGaugesAsync(gauges => gauges is { Connections: 0, AmqpSessions: 0, Links: 0 }, cancellationToken);
        if (!isIdle)
        {
            return new LoadOutcome($"the server was in use before the run: {before}", [], null);
        }

        if (_options.Rate is { } rate)
        {
            // Before the senders start, because nobody waits without a rate.
            _pacer.SetRate(rate);
        }

        Measurement measurement;
        bool drained;
        using (var abort = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken))
        {
            var clients = Enumerable.Range(0, _options.Clients).Select(_ => CreateClient()).ToArray();
            using var stopReceiving = CancellationTokenSource.CreateLinkedTokenSource(abort.Token);
            using var stopSending = CancellationTokenSource.CreateLinkedTokenSource(abort.Token);
            Task[] receivers = [];
            Task[] senders = [];
            try
            {
                receivers = [.. StartReceivers(clients, stopReceiving.Token).Select(task => AbortOnErrorAsync(task, abort))];
                // Without a warm-up, the measurement must count from before the first message. A pause here could hide them all.
                var measuring = MeasureAsync(abort.Token);
                senders = [.. StartSenders(clients, stopSending.Token, abort.Token).Select(task => AbortOnErrorAsync(task, abort))];
                measurement = await measuring;
                await stopSending.CancelAsync();
                await Task.WhenAll(senders);
                drained = await DrainAsync(abort.Token);
                await stopReceiving.CancelAsync();
                await Task.WhenAll(receivers);
                abort.Token.ThrowIfCancellationRequested();
            }
            catch (OperationCanceledException) when (_error is not null && !cancellationToken.IsCancellationRequested)
            {
                // The memory until now can show why.
                return new LoadOutcome($"An operation failed: {Describe(_error)}", [], _samples.Count == 0 ? null : _samples);
            }
            finally
            {
                await abort.CancelAsync();
                // No task may use a client or a token after it is disposed.
                await Task.WhenAll([.. senders, .. receivers]);
                await Task.WhenAll(clients.Select(client => client.DisposeAsync().AsTask()));
            }
        }

        var (isClean, after) = await WaitForGaugesAsync(gauges => gauges == before, cancellationToken);
        return new LoadOutcome(
            FindFailure(measurement, drained, isClean ? null : $"the server did not return to its state before the run. It had {before}, and now has {after}"),
            CreateMetrics(measurement, after),
            measurement.Samples);
    }

    private ServiceBusClient CreateClient()
    {
        Interlocked.Increment(ref _connectionsOpened);
        return new ServiceBusClient(_connectionString);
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
            await abort.CancelAsync();
        }
    }

    /// <summary>With the inner exceptions, because the SDK reports every closed link of a session as a lost lock.</summary>
    private static string Describe(Exception exception)
    {
        var text = $"{exception.GetType().Name}: {exception.Message}";
        return exception.InnerException is { } inner ? $"{text} Caused by {Describe(inner)}" : text;
    }

    // Sending

    private IEnumerable<Task> StartSenders(ServiceBusClient[] clients, CancellationToken stop, CancellationToken cancellationToken)
    {
        var steady = clients.Select(client => new Senders(client)).ToArray();
        return
        [
            .. Enumerable.Range(0, SteadySenders).Select(index => Task.Run(
                () => SendInLoopAsync(block => SendBlockAsync(steady[index % steady.Length], block, cancellationToken), stop, cancellationToken), CancellationToken.None)),
            .. Enumerable.Range(0, ChurningSenders).Select(_ => Task.Run(
                () => SendInLoopAsync(block => VisitAsync(block, cancellationToken), stop, cancellationToken), CancellationToken.None)),
        ];
    }

    private async Task SendInLoopAsync(Func<long, Task> send, CancellationToken stop, CancellationToken cancellationToken)
    {
        while (!stop.IsCancellationRequested)
        {
            try
            {
                await _pacer.WaitAsync(stop);
                await _blocks.WaitAsync(stop);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
            {
                return;
            }

            // The receivers give the place back. An error here ends the whole run, so nobody waits for it then.
            await send(Interlocked.Increment(ref _nextBlock) - 1);
        }
    }

    /// <summary>One visit of a client that does not stay: it connects, sends a block, receives a few messages and leaves.</summary>
    private async Task VisitAsync(long block, CancellationToken cancellationToken)
    {
        await using var client = CreateClient();
        await SendBlockAsync(new Senders(client), block, cancellationToken);
        await using var receiver = client.CreateReceiver(SoakPlan.Queue);
        for (var index = 0; index < ChurnReceives; index++)
        {
            // One at a time, because a receiver that closes keeps the lock of every message in its buffer.
            if (await receiver.ReceiveMessageAsync(ChurnReceiveWait, cancellationToken) is { } message)
            {
                await HandleAsync(receiver, message, SoakStream.Queue, 0, message.LockedUntil, cancellationToken);
            }
        }
    }

    private async Task SendBlockAsync(Senders senders, long block, CancellationToken cancellationToken)
    {
        var first = block * SoakPlan.BlockSize;
        _operations[block] = new SendOperation(0, SoakPlan.DestinationsOfBlock);
        var streams = Enumerable.Range(0, SoakPlan.BlockSize).Select(index => first + index).GroupBy(SoakPlan.StreamOf).ToDictionary(group => group.Key, group => group.ToArray());

        // Half of the messages for the queue and the topic are batches.
        await Task.WhenAll(
            SendAsync(senders.Queue, SoakStream.Queue, streams[SoakStream.Queue][..BatchSize], isBatch: true, cancellationToken),
            SendAsync(senders.Queue, SoakStream.Queue, streams[SoakStream.Queue][BatchSize..], isBatch: false, cancellationToken),
            SendAsync(senders.Topic, SoakStream.Topic, streams[SoakStream.Topic][..10], isBatch: true, cancellationToken),
            SendAsync(senders.Topic, SoakStream.Topic, streams[SoakStream.Topic][10..], isBatch: false, cancellationToken),
            SendAsync(senders.Sessions, SoakStream.Sessions, streams[SoakStream.Sessions], isBatch: false, cancellationToken),
            SendAsync(senders.Locks, SoakStream.Locks, streams[SoakStream.Locks], isBatch: false, cancellationToken));
    }

    private async Task SendAsync(ServiceBusSender sender, SoakStream stream, long[] sequences, bool isBatch, CancellationToken cancellationToken)
    {
        foreach (var chunk in sequences.Chunk(isBatch ? sequences.Length : 1))
        {
            var messages = new ServiceBusMessage[chunk.Length];
            for (var index = 0; index < chunk.Length; index++)
            {
                _tracker.Sending(chunk[index], SoakPlan.DestinationsOf(stream));
                messages[index] = new ServiceBusMessage(_body.Create(chunk[index]));
                if (SoakPlan.SessionOf(chunk[index]) is { } session)
                {
                    messages[index].SessionId = session;
                }
            }

            await sender.SendMessagesAsync(messages, cancellationToken);
            foreach (var sequence in chunk)
            {
                _tracker.Accepted(sequence);
            }
        }
    }

    // Receiving

    private IEnumerable<Task> StartReceivers(ServiceBusClient[] clients, CancellationToken stop)
    {
        foreach (var client in clients)
        {
            yield return Run(() => ReceiveInLoopAsync(client.CreateReceiver(SoakPlan.Queue), SoakStream.Queue, 0, stop));
            yield return Run(() => ReceiveInLoopAsync(client.CreateReceiver(SoakPlan.Queue), SoakStream.Queue, 0, stop));
            var expiring = Channel.CreateUnbounded<ExpiringDelivery>();
            yield return Run(() => ReceiveInLoopAsync(client.CreateReceiver(SoakPlan.LockQueue), SoakStream.Locks, 0, stop, expiring.Writer));
            yield return Run(() => AnswerTooLateAsync(expiring.Reader, stop));
            for (var subscription = 0; subscription < SoakPlan.Subscriptions; subscription++)
            {
                var destination = subscription;
                yield return Run(() => ReceiveInLoopAsync(
                    client.CreateReceiver(SoakPlan.Topic, Preset.SubscriptionName(destination)), SoakStream.Topic, destination, stop));
            }

            var deadLetters = new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter };
            yield return Run(() => ReceiveInLoopAsync(client.CreateReceiver(SoakPlan.Queue, deadLetters), SoakStream.Queue, 0, stop));
            yield return Run(() => ReceiveInLoopAsync(client.CreateReceiver(SoakPlan.LockQueue, deadLetters), SoakStream.Locks, 0, stop));
        }

        for (var index = 0; index < SessionReceivers; index++)
        {
            var client = clients[index % clients.Length];
            yield return Run(() => ReceiveSessionsAsync(client, stop));
        }

        static Task Run(Func<Task> action) => Task.Run(action, CancellationToken.None);
    }

    private async Task ReceiveInLoopAsync(
        ServiceBusReceiver receiver, SoakStream stream, int destination, CancellationToken stop, ChannelWriter<ExpiringDelivery>? expiring = null)
    {
        await using (receiver)
        {
            while (!stop.IsCancellationRequested)
            {
                IReadOnlyList<ServiceBusReceivedMessage> messages;
                try
                {
                    messages = await receiver.ReceiveMessagesAsync(100, ReceiveWait, stop);
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested)
                {
                    return;
                }

                await Task.WhenAll(messages.Select(message => HandleAsync(receiver, message, stream, destination, message.LockedUntil, stop, expiring)));
            }
        }
    }

    /// <summary>
    /// Completes each message shortly after its lock has expired, as a slow application does. The server must refuse that. Without
    /// any answer, it would keep the delivery until the link closes.
    /// </summary>
    private async Task AnswerTooLateAsync(ChannelReader<ExpiringDelivery> expiring, CancellationToken stop)
    {
        try
        {
            // All locks have the same length, so they expire in this order.
            await foreach (var (receiver, message, delivery) in expiring.ReadAllAsync(stop))
            {
                var wait = delivery.LockedUntil + LateBy - TimeProvider.System.GetUtcNow();
                if (wait > TimeSpan.Zero)
                {
                    await Task.Delay(wait, stop);
                }

                try
                {
                    await receiver.CompleteMessageAsync(message, stop);
                    _tracker.CompletedTooLate(delivery);
                }
                catch (ServiceBusException exception) when (exception.Reason == ServiceBusFailureReason.MessageLockLost)
                {
                }

                Interlocked.Decrement(ref _unanswered);
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
        }
    }

    /// <summary>Takes one session after another, and leaves each when no message comes for a moment.</summary>
    private async Task ReceiveSessionsAsync(ServiceBusClient client, CancellationToken stop)
    {
        // The session whose lock was lost. It can be empty, and then only somebody who asks for it by name can remove its state.
        string? lost = null;
        // This receiver has set the state of a session, and must still remove it.
        var hasState = false;
        while (!stop.IsCancellationRequested)
        {
            ServiceBusSessionReceiver receiver;
            var start = TimeProvider.System.GetTimestamp();
            try
            {
                receiver = lost is null
                    ? await client.AcceptNextSessionAsync(SoakPlan.SessionQueue, cancellationToken: stop)
                    : await client.AcceptSessionAsync(SoakPlan.SessionQueue, lost, cancellationToken: stop);
                lost = null;
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                return;
            }
            catch (ServiceBusException exception) when (exception.Reason == ServiceBusFailureReason.ServiceTimeout)
            {
                // No session has messages.
                continue;
            }
            catch (ServiceBusException exception) when (exception.Reason == ServiceBusFailureReason.SessionLockLost
                && TimeProvider.System.GetElapsedTime(start) >= _options.SessionLock)
            {
                // The lock was over before the client had opened its link, for example because the process was paused.
                continue;
            }
            catch (ServiceBusException exception) when (exception.Reason == ServiceBusFailureReason.SessionCannotBeLocked)
            {
                // Another receiver has the lost session. It can lose it too.
                try
                {
                    await Task.Delay(SessionIdle, stop);
                }
                catch (OperationCanceledException)
                {
                    return;
                }

                continue;
            }

            await using (receiver)
            {
                try
                {
                    if (!hasState)
                    {
                        // Before the call, because the server can set the state and the answer can be lost.
                        hasState = true;
                        Interlocked.Increment(ref _statesToRemove);
                    }

                    await receiver.SetSessionStateAsync(new BinaryData("busy"u8.ToArray()), stop);
                    while (await receiver.ReceiveMessagesAsync(100, SessionIdle, stop) is { Count: > 0 } messages)
                    {
                        await Task.WhenAll(messages.Select(message =>
                            HandleAsync(receiver, message, SoakStream.Sessions, 0, receiver.SessionLockedUntil, stop)));
                    }

                    if (_beforeLeavingSession is not null)
                    {
                        await _beforeLeavingSession(receiver);
                    }

                    // A server keeps the state of a session until somebody removes it.
                    await receiver.SetSessionStateAsync(null, stop);
                    hasState = false;
                    Interlocked.Decrement(ref _statesToRemove);
                }
                catch (OperationCanceledException) when (stop.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception exception) when (IsLockLost(exception, receiver) && TimeProvider.System.GetUtcNow() >= receiver.SessionLockedUntil)
                {
                    // The client was too slow.
                    lost = receiver.SessionId;
                }
                catch (Exception exception) when (IsLockLost(exception, receiver))
                {
                    throw new InvalidOperationException(string.Create(CultureInfo.InvariantCulture,
                        $"The lock of {receiver.SessionId} was lost {(receiver.SessionLockedUntil - TimeProvider.System.GetUtcNow()).TotalSeconds:0.000} seconds before its end."), exception);
                }
            }
        }
    }

    private async Task HandleAsync(
        ServiceBusReceiver receiver, ServiceBusReceivedMessage message, SoakStream stream, int destination, DateTimeOffset lockedUntil,
        CancellationToken cancellationToken, ChannelWriter<ExpiringDelivery>? expiring = null)
    {
        if (!_body.TryReadSequence(message.Body.ToMemory().Span, out var sequence) || SoakPlan.StreamOf(sequence) != stream)
        {
            Interlocked.Increment(ref _foreign);
            await RemoveAsync(receiver, message, cancellationToken);
            return;
        }

        var isDead = receiver.EntityPath.EndsWith("$DeadLetterQueue", StringComparison.OrdinalIgnoreCase);
        var delivery = new SoakDelivery(
            sequence, destination, message.DeliveryCount, lockedUntil - LockOf(stream), lockedUntil, isDead ? message.DeadLetterReason ?? "" : null);
        if (_tracker.Arrived(delivery, SoakPlan.MaxDeliveriesOf(stream)) is not { } number)
        {
            // Reported. Without this it would come back again and again.
            await RemoveAsync(receiver, message, cancellationToken);
            return;
        }

        if (number == SoakTracker.Late)
        {
            if (await RemoveAsync(receiver, message, cancellationToken))
            {
                _tracker.CompletedTooLate(delivery);
            }

            return;
        }

        try
        {
            switch (isDead ? SoakFate.Complete : SoakPlan.FateOf(sequence))
            {
                case SoakFate.ExpireOnce when message.DeliveryCount == 1:
                case SoakFate.ExpireAlways:
                    _tracker.LeftToExpire(sequence, destination, number);
                    Interlocked.Increment(ref _unanswered);
                    expiring!.TryWrite(new ExpiringDelivery(receiver, message, delivery));
                    if (number == 1)
                    {
                        FinishOne(sequence);
                    }

                    return;
                case SoakFate.Abandon when message.DeliveryCount == 1:
                    _tracker.Abandoning(sequence, destination, number);
                    await receiver.AbandonMessageAsync(message, cancellationToken: cancellationToken);
                    return;
                case SoakFate.DeadLetter:
                    _tracker.DeadLettering(sequence, destination, number);
                    await receiver.DeadLetterMessageAsync(message, "soak", cancellationToken: cancellationToken);
                    return;
                default:
                    await receiver.CompleteMessageAsync(message, cancellationToken);
                    _tracker.Settled(sequence, destination);
                    break;
            }
        }
        catch (Exception exception) when (IsLockLost(exception, receiver))
        {
            _tracker.LockLost(delivery, number, TimeProvider.System.GetUtcNow());
            return;
        }

        // The messages of the lock queue were finished when the first lock was left to expire.
        if (stream != SoakStream.Locks || number == 1)
        {
            FinishOne(sequence);
        }
    }

    private TimeSpan LockOf(SoakStream stream) => stream == SoakStream.Sessions ? _options.SessionLock : SoakPlan.LockOf(stream);

    /// <summary>
    /// The SDK closes the receiver of a session when its lock is lost, and then refuses every call. A call that opens the link
    /// again at that moment is refused by the server when another receiver has the session.
    /// </summary>
    private static bool IsLockLost(Exception exception, ServiceBusReceiver receiver) => exception is
        ServiceBusException { Reason: ServiceBusFailureReason.MessageLockLost or ServiceBusFailureReason.SessionLockLost }
        || (receiver is ServiceBusSessionReceiver
            && exception is ObjectDisposedException or ServiceBusException { Reason: ServiceBusFailureReason.SessionCannotBeLocked });

    /// <summary>
    /// Completes a message that the tracker does not follow. Returns false when its lock is lost, which must not hide a report.
    /// </summary>
    private static async Task<bool> RemoveAsync(ServiceBusReceiver receiver, ServiceBusReceivedMessage message, CancellationToken cancellationToken)
    {
        try
        {
            await receiver.CompleteMessageAsync(message, cancellationToken);
            return true;
        }
        catch (Exception exception) when (IsLockLost(exception, receiver))
        {
            return false;
        }
    }

    /// <summary>Makes room for another block when every message of this one has been handled at one destination.</summary>
    private void FinishOne(long sequence)
    {
        var block = sequence / SoakPlan.BlockSize;
        if (_operations.TryGetValue(block, out var operation) && operation.CompleteMessage())
        {
            _operations.TryRemove(block, out _);
            _blocks.Release();
        }
    }

    // Measuring

    private async Task<Measurement> MeasureAsync(CancellationToken cancellationToken)
    {
        double? peak = null;
        var rate = _options.Rate;
        await Task.Delay(_options.WarmUp, _time, cancellationToken);
        if (rate is null)
        {
            var finishedBefore = _tracker.Finished;
            var peakStart = _time.GetTimestamp();
            await Task.Delay(_options.PeakDuration, _time, cancellationToken);
            peak = (_tracker.Finished - finishedBefore) / _time.GetElapsedTime(peakStart).TotalSeconds;
            rate = Math.Max(1, peak.Value * _options.Load);
            _pacer.SetRate(rate.Value);
        }

        var start = _time.GetTimestamp();
        var finished = _tracker.Finished;
        var toolCpu = Environment.CpuUsage.TotalTime;
        var serverCpu = _readServer()?.CpuTime;
        var most = new ServerGauges(0, 0, 0, 0, 0);
        using var tool = Process.GetCurrentProcess();
        while (true)
        {
            var gauges = await _gauges.ReadAsync(cancellationToken);
            _tracker.ForgetOld();
            most = new ServerGauges(
                Math.Max(most.Connections, gauges.Connections), Math.Max(most.AmqpSessions, gauges.AmqpSessions), Math.Max(most.Links, gauges.Links),
                Math.Max(most.Messages, gauges.Messages), Math.Max(most.CountedBytes, gauges.CountedBytes));
            tool.Refresh();
            var server = _readServer();
            var elapsed = _time.GetElapsedTime(start);
            _samples.Add(new MemorySample(
                elapsed.TotalSeconds, _tracker.Finished - finished, tool.WorkingSet64, server?.RssBytes, server?.CgroupBytes,
                gauges.Connections, gauges.Links, gauges.Messages, gauges.CountedBytes));
            if (elapsed >= _options.Duration)
            {
                break;
            }

            var next = _options.SampleInterval * _samples.Count;
            var wait = (next < _options.Duration ? next : _options.Duration) - _time.GetElapsedTime(start);
            if (wait > TimeSpan.Zero)
            {
                await Task.Delay(wait, _time, cancellationToken);
            }
        }

        var seconds = _time.GetElapsedTime(start).TotalSeconds;
        return new Measurement(
            peak, rate.Value, (_tracker.Finished - finished) / seconds, _tracker.Finished - finished,
            (Environment.CpuUsage.TotalTime - toolCpu).TotalSeconds / seconds, (_readServer()?.CpuTime - serverCpu)?.TotalSeconds / seconds, _samples, most);
    }

    /// <summary>
    /// Waits until every message is settled and the receivers have nothing left to do. Returns false when that does not happen.
    /// </summary>
    private async Task<bool> DrainAsync(CancellationToken cancellationToken)
    {
        var limit = new ProgressLimit(TimeProvider.System, _options.DrainLimit);
        var last = ReadProgress();
        // A receiver that lost a session needs as long as the lock to notice. If it stopped before it removed the state, the
        // server would keep that state, and the run would report it as a leak.
        while (_tracker.UnderWay > 0 || Volatile.Read(ref _unanswered) > 0 || Volatile.Read(ref _statesToRemove) > 0)
        {
            await Task.Delay(50, cancellationToken);
            var now = ReadProgress();
            if (now != last)
            {
                last = now;
                limit.Restart();
            }
            else if (limit.HasPassed())
            {
                return false;
            }
        }

        await Task.Delay(_options.QuietPeriod, cancellationToken);
        return true;

        (long, long, int, int) ReadProgress() =>
            (_tracker.Finished, _tracker.Redelivered, Volatile.Read(ref _unanswered), Volatile.Read(ref _statesToRemove));
    }

    private async Task<(bool IsMet, ServerGauges Last)> WaitForGaugesAsync(Func<ServerGauges, bool> condition, CancellationToken cancellationToken)
    {
        var limit = new ProgressLimit(_time, _options.SettleLimit);
        while (true)
        {
            var gauges = await _gauges.ReadAsync(cancellationToken);
            if (condition(gauges))
            {
                return (true, gauges);
            }

            if (limit.HasPassed())
            {
                return (false, gauges);
            }

            await Task.Delay(GaugeInterval, _time, cancellationToken);
        }
    }

    private string? FindFailure(Measurement measurement, bool drained, string? leftOver)
    {
        var memory = SoakMemory.Create(measurement.Samples, _options.Duration);
        var most = measurement.Most;
        string?[] problems =
        [
            measurement.Finished == 0 ? "no message was measured" : null,
            drained ? null
                : _tracker.UnderWay > 0 ? string.Create(CultureInfo.InvariantCulture, $"{_tracker.UnderWay} accepted messages were lost")
                : string.Create(CultureInfo.InvariantCulture, $"the receivers did not finish: {_unanswered} late answers and {_statesToRemove} session states were left"),
            _tracker.Problems == 0 ? null : string.Create(
                CultureInfo.InvariantCulture, $"{_tracker.Problems} messages arrived or lost their lock without a reason ({string.Join("; ", _tracker.Examples)})"),
            _foreign == 0 ? null : string.Create(CultureInfo.InvariantCulture, $"{_foreign} messages arrived at the wrong place or were changed"),
            memory is null ? "the memory of the server could not be read"
                : Math.Abs(memory.ChangePercent) <= _options.MemoryChangePercent ? null
                : string.Create(CultureInfo.InvariantCulture, $"the memory of the server changed by {memory.ChangePercent:0.0}% between the second and the last quarter"),
            // Zero after the run means nothing when these were never above it.
            most.Connections > 0 && most.AmqpSessions > 0 && most.Links > 0 && most.CountedBytes > 0 ? null : $"the gauges did not show the load: at most {most}",
            leftOver,
        ];
        var found = problems.OfType<string>().ToArray();
        return found.Length == 0 ? null : string.Join(", ", found);
    }

    private List<Metric> CreateMetrics(Measurement measurement, ServerGauges after)
    {
        var memory = SoakMemory.Create(measurement.Samples, _options.Duration);
        return
        [
            new("peak", "messages/s", measurement.Peak, Better.Neither, measurement.Peak is null ? "Not measured, because the rate was given." : "The mix without a fixed rate, before the run."),
            new("rate", "messages/s", measurement.Rate, Better.Neither, "What the run tried to send."),
            new("throughput", "messages/s", measurement.Throughput, Better.Neither, "Finished everywhere. A message for the topic counts once."),
            new("messages", "messages", measurement.Finished, Better.Neither),
            new("tool-cpu", "CPUs", measurement.ToolCpus, Better.Neither),
            new("server-cpu", "CPUs", measurement.ServerCpus, Better.Lower),
            new("server-rss-second-quarter", "bytes", memory?.EarlyBytes, Better.Lower),
            new("server-rss-last-quarter", "bytes", memory?.LateBytes, Better.Lower),
            new("server-rss-change", "%", memory?.ChangePercent, Better.Neither, string.Create(CultureInfo.InvariantCulture, $"At most {_options.MemoryChangePercent}% either way.")),
            new("server-rss-max", "bytes", measurement.Samples.Max(sample => sample.ServerRssBytes), Better.Lower),
            new("connections-opened", "connections", Interlocked.Read(ref _connectionsOpened), Better.Neither, "During the whole run, also before the measurement."),
            new("redelivered", "deliveries", _tracker.Redelivered, Better.Neither, "Arrived again for a reason."),
            new("locks-expired", "locks", _tracker.Expired, Better.Neither),
            new("dead-lettered", "messages", _tracker.DeadLettered, Better.Neither),
            new("unseen-deliveries", "deliveries", _tracker.Unseen, Better.Neither, "In the delivery count, but not received. A client that closes can cause them."),
            new("late-deliveries", "deliveries", _tracker.LateArrivals, Better.Neither, "Unseen deliveries that a client returned after all, when their lock was over. A pause of the client can cause them."),
            new("connections-max", "connections", measurement.Most.Connections, Better.Neither),
            new("amqp-sessions-max", "sessions", measurement.Most.AmqpSessions, Better.Neither),
            new("links-max", "links", measurement.Most.Links, Better.Neither),
            new("counted-memory-max", "bytes", measurement.Most.CountedBytes, Better.Neither),
            new("connections-after", "connections", after.Connections, Better.Neither),
            new("amqp-sessions-after", "sessions", after.AmqpSessions, Better.Neither),
            new("links-after", "links", after.Links, Better.Neither),
            new("messages-after", "messages", after.Messages, Better.Neither),
            new("counted-memory-after", "bytes", after.CountedBytes, Better.Neither),
        ];
    }

    private sealed record ExpiringDelivery(ServiceBusReceiver Receiver, ServiceBusReceivedMessage Message, SoakDelivery Delivery);

    private sealed class Senders(ServiceBusClient client)
    {
        public ServiceBusSender Queue { get; } = client.CreateSender(SoakPlan.Queue);

        public ServiceBusSender Topic { get; } = client.CreateSender(SoakPlan.Topic);

        public ServiceBusSender Sessions { get; } = client.CreateSender(SoakPlan.SessionQueue);

        public ServiceBusSender Locks { get; } = client.CreateSender(SoakPlan.LockQueue);
    }

    private sealed record Measurement(
        double? Peak, double Rate, double Throughput, long Finished, double ToolCpus, double? ServerCpus, List<MemorySample> Samples, ServerGauges Most);
}

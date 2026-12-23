using System.Text.Json.Serialization;
using Azure.Messaging.ServiceBus;
using Route127.Bench.Common;

namespace Route127.Bench.Footprint;

/// <summary>What fills the memory budget.</summary>
internal enum FullBudgetLoad
{
    /// <summary>Batches of messages of 100 bytes, for which the overhead counts most.</summary>
    Tiny,

    /// <summary>Batches of messages of 1 KB.</summary>
    Small,

    /// <summary>Messages of 250 KB, near the limit of 256 KB for a message with its headers.</summary>
    Large,

    /// <summary>Batches of 1 KB messages and messages of 250 KB in turns, so that the free memory has gaps of many sizes.</summary>
    Mixed,

    /// <summary>Batches of messages of 1 KB to a topic with ten subscriptions.</summary>
    Topic,
}

internal sealed record FullBudgetOptions(FullBudgetLoad Load, TimeSpan Duration);

/// <summary>What one server needed. The peaks are those of the kernel, so no moment is missed.</summary>
/// <param name="PeakRssBytes">The highest resident memory of the process.</param>
/// <param name="PeakCgroupBytes">The highest memory of the container, with socket buffers and cached files. Null without cgroup version 2.</param>
/// <param name="LimitHits">How often the container needed more than its limit, and the kernel had to free memory first.</param>
/// <param name="HeldAtFirstRefusal">The messages that the server held when the budget was used for the first time.</param>
/// <param name="Accepted">The messages that were sent.</param>
/// <param name="Received">The messages that were completed. A message on a topic counts once for each subscription.</param>
/// <param name="Refusals">The sends that were refused because the budget was used.</param>
internal sealed record FullBudgetReading(
    long PeakRssBytes, long? PeakCgroupBytes, long? LimitHits, long HeldAtFirstRefusal, long Accepted, long Received, long Refusals);

[JsonSerializable(typeof(FullBudgetOptions))]
[JsonSerializable(typeof(FullBudgetReading))]
internal sealed partial class FullBudgetJson : JsonSerializerContext;

/// <summary>
/// Fills the memory budget of the server in this process namespace, and keeps it nearly full while clients send and receive.
/// </summary>
/// <remarks>
/// The senders never stop. Each refusal lets the receivers take a part of the messages, so that the server accepts more and the
/// budget fills again. How full it is therefore does not depend on whether sending or receiving is faster on this machine.
/// </remarks>
internal sealed class FullBudgetProbe
{
    private const string Queue = "bench-queue";
    private const string Topic = "bench-topic";
    private const int Subscriptions = 10;
    private const int Senders = 8;
    private const int ReceiversOfQueue = 8;
    private const int BatchCount = 100;
    private const int LargeBytes = 250 * 1024;

    /// <summary>The part of the messages that is received after a refusal. The server accepts messages again below 90% of the budget.</summary>
    private const double DrainedPart = 0.15;

    /// <summary>A server without a budget would take messages until this time. Only to end a run that cannot give a result.</summary>
    private static readonly TimeSpan FillLimit = TimeSpan.FromMinutes(5);

    /// <summary>For one operation of a client. Only to end a run that hangs.</summary>
    private static readonly TimeSpan OperationLimit = TimeSpan.FromMinutes(5);

    private readonly FullBudgetLoad _load;

    // Set by each refusal. The receivers reset it when they have taken their part.
    private readonly SemaphoreSlim _refused = new(0, 1);
    private long _accepted;
    private long _received;
    private long _refusals;
    private long _heldAtFirstRefusal;

    internal FullBudgetProbe(FullBudgetLoad load) => _load = load;

    internal long Received => Interlocked.Read(ref _received);

    internal long Refusals => Interlocked.Read(ref _refusals);

    private string[] Sources => _load == FullBudgetLoad.Topic
        ? [.. Enumerable.Range(0, Subscriptions).Select(index => $"{Topic}/Subscriptions/sub-{index}")]
        : [Queue];

    public static async Task<FullBudgetReading> RunAsync(string host, int port, int processId, FullBudgetOptions options, CancellationToken cancellationToken)
    {
        HealthProbe.WaitUntilReady(host, HealthProbe.DefaultPort, TimeSpan.FromSeconds(30), cancellationToken);
        var probe = new FullBudgetProbe(options.Load);
        await probe.LoadAsync(AmqpCheck.ConnectionString(host, port), token => Task.Delay(options.Duration, token), cancellationToken);
        var peak = ProcFs.ReadPeak(processId);
        return new FullBudgetReading(
            peak.RssBytes, peak.CgroupBytes, peak.CgroupLimitHits, probe._heldAtFirstRefusal, probe._accepted, probe._received, probe._refusals);
    }

    /// <summary>Fills the budget, and then keeps the load running until a task ends.</summary>
    /// <param name="connectionString">The server.</param>
    /// <param name="waitForEnd">Starts that task after the first refusal.</param>
    /// <param name="cancellationToken">Ends the run early.</param>
    /// <exception cref="TimeoutException">The server never refused a message.</exception>
    internal async Task LoadAsync(string connectionString, Func<CancellationToken, Task> waitForEnd, CancellationToken cancellationToken)
    {
        // An operation that fails for another reason than the budget ends the run.
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var work = Enumerable.Range(0, Senders).Select(index => Task.Run(() => SendAsync(connectionString, index, stop.Token), CancellationToken.None))
            .Append(Task.Run(() => ReceiveAsync(connectionString, waitForEnd, stop), CancellationToken.None))
            .ToList();
        try
        {
            while (work.Count > 0)
            {
                var finished = await Task.WhenAny(work);
                work.Remove(finished);
                await finished;
            }
        }
        finally
        {
            await stop.CancelAsync();
            await Task.WhenAll(work).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }

        cancellationToken.ThrowIfCancellationRequested();
    }

    private async Task SendAsync(string connectionString, int index, CancellationToken stop)
    {
        await using var client = CreateClient(connectionString);
        var small = new byte[_load == FullBudgetLoad.Tiny ? 100 : 1024];
        var large = new byte[LargeBytes];
        for (var turn = index; !stop.IsCancellationRequested;)
        {
            // A new sender after each refusal does not wait as long as the SDK would. It is the client that behaves worst.
            await using var sender = client.CreateSender(_load == FullBudgetLoad.Topic ? Topic : Queue);
            try
            {
                while (true)
                {
                    var isLarge = _load == FullBudgetLoad.Large || (_load == FullBudgetLoad.Mixed && turn % 2 == 0);
                    var messages = Enumerable.Range(0, isLarge ? 1 : BatchCount).Select(_ => new ServiceBusMessage(isLarge ? large : small)).ToArray();
                    await sender.SendMessagesAsync(messages, stop);
                    Interlocked.Add(ref _accepted, messages.Length);
                    turn++;
                }
            }
            catch (ServiceBusException exception) when (exception.Reason == ServiceBusFailureReason.ServiceBusy)
            {
                OnRefused();
                turn++;
            }
            catch (OperationCanceledException) when (stop.IsCancellationRequested)
            {
                return;
            }
        }
    }

    private void OnRefused()
    {
        if (Interlocked.Increment(ref _refusals) == 1)
        {
            // Nothing is received before the first refusal.
            Volatile.Write(ref _heldAtFirstRefusal, Interlocked.Read(ref _accepted));
        }

        try
        {
            _refused.Release();
        }
        catch (SemaphoreFullException)
        {
            // The receivers know already.
        }
    }

    /// <summary>Waits until the budget is used, and then receives after each refusal until the time is over.</summary>
    private async Task ReceiveAsync(string connectionString, Func<CancellationToken, Task> waitForEnd, CancellationTokenSource stop)
    {
        var perSource = _load == FullBudgetLoad.Topic ? 1 : ReceiversOfQueue;
        var end = Task.CompletedTask;
        var clients = Enumerable.Range(0, Sources.Length * perSource).Select(_ => CreateClient(connectionString)).ToArray();
        try
        {
            var receivers = clients.Select((client, index) => client.CreateReceiver(Sources[index % Sources.Length])).ToArray();
            if (!await _refused.WaitAsync(FillLimit, stop.Token))
            {
                throw new TimeoutException($"The server refused no message in {FillLimit.TotalMinutes} minutes, so it has no memory budget.");
            }

            end = StopAsync();
            while (true)
            {
                var held = Interlocked.Read(ref _accepted) - (Interlocked.Read(ref _received) / Sources.Length);
                var share = Math.Max(1, (int)(held * DrainedPart / perSource));
                await Task.WhenAll(receivers.Select(receiver => ReceiveAsync(receiver, share, stop.Token)));

                // Refusals from before there was room. When the budget is full again already, the next refusal follows soon.
                await _refused.WaitAsync(TimeSpan.Zero, stop.Token);
                await _refused.WaitAsync(stop.Token);
            }
        }
        catch (OperationCanceledException) when (stop.IsCancellationRequested)
        {
            // The time is over.
        }
        finally
        {
            await stop.CancelAsync();
            await end;
            await Task.WhenAll(clients.Select(client => client.DisposeAsync().AsTask()));
        }

        async Task StopAsync()
        {
            await waitForEnd(stop.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            await stop.CancelAsync();
        }
    }

    private async Task ReceiveAsync(ServiceBusReceiver receiver, int count, CancellationToken stop)
    {
        while (count > 0)
        {
            var messages = await receiver.ReceiveMessagesAsync(Math.Min(count, BatchCount), TimeSpan.FromSeconds(1), stop);
            if (messages.Count == 0)
            {
                return;
            }

            await Task.WhenAll(messages.Select(message => receiver.CompleteMessageAsync(message, stop)));
            Interlocked.Add(ref _received, messages.Count);
            count -= messages.Count;
        }
    }

    // Without retries, a limit that passes ends the run. A busy machine must not reach one.
    private static ServiceBusClient CreateClient(string connectionString) => new(connectionString, new ServiceBusClientOptions
    {
        ConnectionIdleTimeout = OperationLimit,
        RetryOptions = { MaxRetries = 0, TryTimeout = OperationLimit },
    });
}

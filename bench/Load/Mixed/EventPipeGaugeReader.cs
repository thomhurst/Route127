using System.Diagnostics.Tracing;
using System.Globalization;
using Microsoft.Diagnostics.NETCore.Client;
using Microsoft.Diagnostics.Tracing;

namespace Route127.Bench.Load.Mixed;

/// <summary>
/// Reads the gauges of another process through its diagnostic socket, as <c>dotnet-counters</c> does. The two processes must
/// share <c>/tmp</c> and their process ids.
/// </summary>
internal sealed class EventPipeGaugeReader : IServerGaugeReader
{
    private const string Provider = "System.Diagnostics.Metrics";
    private const long TimeSeriesValues = 0x2;

    /// <summary>The server measures every second. Only to end a run that hangs, because a busy machine can be slow.</summary>
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(5);

    private readonly EventPipeSession _session;
    private readonly EventPipeEventSource _source;
    private readonly Task _reading;
    private readonly Lock _lock = new();

    // Only the thread that reads the events uses these.
    private Dictionary<string, long> _totals = [];
    private bool _isWhole;

    private TaskCompletionSource<Dictionary<string, long>> _next = CreateNext();

    private EventPipeGaugeReader(EventPipeSession session, string sessionId)
    {
        _session = session;
        _source = new EventPipeEventSource(session.EventStream);
        _source.Dynamic.All += traceEvent => OnEvent(traceEvent, sessionId);
        _reading = Task.Factory.StartNew(Read, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
    }

    public static async Task<EventPipeGaugeReader> StartAsync(int processId, CancellationToken cancellationToken)
    {
        var sessionId = Guid.NewGuid().ToString("N");
        var provider = new EventPipeProvider(Provider, EventLevel.Informational, TimeSeriesValues, new Dictionary<string, string>
        {
            ["SessionId"] = sessionId,
            ["Metrics"] = string.Join(',', ServerGauges.Instruments.Select(name => $"{ServerGauges.MeterName}\\{name}")),
            ["RefreshInterval"] = "1",
            ["MaxTimeSeries"] = "1000",
            ["MaxHistograms"] = "1",
        });
        var session = await new DiagnosticsClient(processId).StartEventPipeSessionAsync([provider], requestRundown: false, circularBufferMB: 16, cancellationToken);
        // The constructor of the source waits for the first bytes.
        return await Task.Run(() => new EventPipeGaugeReader(session, sessionId), cancellationToken);
    }

    public async Task<ServerGauges> ReadAsync(CancellationToken cancellationToken)
    {
        // The next values can come from a measurement that has begun already. Those after them cannot.
        await NextAsync();
        return ServerGauges.Create(await NextAsync());

        Task<Dictionary<string, long>> NextAsync()
        {
            lock (_lock)
            {
                return _next.Task.WaitAsync(Limit, cancellationToken);
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            await _session.StopAsync(CancellationToken.None);
        }
        catch (Exception exception) when (exception is IOException or ServerNotAvailableException or TimeoutException)
        {
            // The server is gone.
        }

        await _reading;
        _source.Dispose();
        _session.Dispose();
    }

    private void Read()
    {
        try
        {
            _source.Process();
            Fail(new InvalidOperationException("The server has stopped sending its gauges."));
        }
        catch (Exception exception)
        {
            Fail(new InvalidOperationException($"The gauges of the server cannot be read: {exception.Message}", exception));
        }
    }

    private void OnEvent(TraceEvent traceEvent, string sessionId)
    {
        if (traceEvent.ProviderName != Provider)
        {
            return;
        }

        switch (traceEvent.EventName)
        {
            case "Collection/Start" when IsOurs():
                _totals = [];
                _isWhole = true;
                break;
            case "GaugeValuePublished" when IsOurs():
                var name = (string)traceEvent.PayloadByName("instrumentName");
                if (double.TryParse((string)traceEvent.PayloadByName("lastValue"), CultureInfo.InvariantCulture, out var value))
                {
                    _totals[name] = _totals.GetValueOrDefault(name) + (long)value;
                }

                break;
            // The first collection can begin before the instruments are known.
            case "Collection/Stop" when IsOurs() && _isWhole && _totals.Count > 0:
                Publish(_totals);
                break;
            case "Error" or "TimeSeriesLimitReached" or "ObservableInstrumentCallbackError" or "MultipleSessionsNotSupportedError":
                Fail(new InvalidOperationException($"The server cannot report its gauges: {traceEvent.FormattedMessage ?? traceEvent.EventName}"));
                break;
        }

        bool IsOurs() => (string)traceEvent.PayloadByName("sessionId") == sessionId;
    }

    private void Publish(Dictionary<string, long> totals)
    {
        TaskCompletionSource<Dictionary<string, long>> current;
        lock (_lock)
        {
            if (_next.Task.IsFaulted)
            {
                return;
            }

            current = _next;
            _next = CreateNext();
        }

        current.SetResult(totals);
    }

    private void Fail(Exception exception)
    {
        lock (_lock)
        {
            _next.TrySetException(exception);
            // Nobody may be waiting.
            _ = _next.Task.Exception;
        }
    }

    private static TaskCompletionSource<Dictionary<string, long>> CreateNext() => new(TaskCreationOptions.RunContinuationsAsynchronously);
}

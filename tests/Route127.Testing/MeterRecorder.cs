using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

namespace Route127.Testing;

/// <summary>Adds up what the counters of one meter report, and reads its gauges.</summary>
public sealed class MeterRecorder : IDisposable
{
    private readonly ConcurrentDictionary<string, long> _counters = new();
    private readonly ConcurrentDictionary<string, long> _gauges = new();
    private readonly ConcurrentDictionary<string, Instrument> _instruments = new();
    private readonly MeterListener _listener = new();
    private int _calls;

    /// <summary>Starts to listen to every instrument of a meter.</summary>
    public MeterRecorder(Meter meter)
    {
        _listener.InstrumentPublished = (instrument, listener) =>
        {
            if (ReferenceEquals(instrument.Meter, meter))
            {
                _instruments[instrument.Name] = instrument;
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _listener.MeasurementsCompleted = (instrument, _) => _instruments.TryRemove(instrument.Name, out Instrument? _);
        _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            var key = GetKey(instrument.Name, tags);
            if (instrument.IsObservable)
            {
                _gauges[key] = value;
                return;
            }

            Interlocked.Increment(ref _calls);
            _counters.AddOrUpdate(key, value, (_, total) => total + value);
        });
        _listener.Start();
    }

    /// <summary>The instruments that exist, by name.</summary>
    public IReadOnlyDictionary<string, Instrument> Instruments => _instruments;

    /// <summary>How often a counter was changed.</summary>
    public int Calls => Volatile.Read(ref _calls);

    /// <summary>
    /// The total of every counter so far, for example <c>route127.messages.settled{entity=queue,outcome=complete}=2</c>, sorted and
    /// one per line.
    /// </summary>
    public string Counters => Format(_counters);

    /// <summary>Reads the gauges now, and returns those whose name starts with a prefix, in the form of <see cref="Counters"/>.</summary>
    public string ReadGauges(string prefix)
    {
        _gauges.Clear();
        _listener.RecordObservableInstruments();

        return Format(_gauges.Where(gauge => gauge.Key.StartsWith(prefix, StringComparison.Ordinal)));
    }

    /// <inheritdoc/>
    public void Dispose() => _listener.Dispose();

    private static string Format(IEnumerable<KeyValuePair<string, long>> values) =>
        string.Join('\n', values.Select(value => $"{value.Key}={value.Value}").Order(StringComparer.Ordinal));

    private static string GetKey(string name, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        var texts = new List<string>();
        foreach (var tag in tags)
        {
            texts.Add($"{tag.Key}={tag.Value}");
        }

        return texts.Count == 0 ? name : $"{name}{{{string.Join(',', texts)}}}";
    }
}

using System.Collections.Concurrent;
using Route127.Azure.Broker;

namespace Route127.Testing;

/// <summary>Reads properties from dictionaries instead of encoded bytes.</summary>
public sealed class FakeMessagePropertyReader : IMessagePropertyReader
{
    private readonly Dictionary<string, PropertyValue> _system;
    private readonly Dictionary<string, PropertyValue> _user;

    /// <summary>Copies the dictionaries. Names are compared without regard to case.</summary>
    public FakeMessagePropertyReader(
        IReadOnlyDictionary<string, PropertyValue>? user = null, IReadOnlyDictionary<string, PropertyValue>? system = null)
    {
        _user = new Dictionary<string, PropertyValue>(user ?? new Dictionary<string, PropertyValue>(), StringComparer.OrdinalIgnoreCase);
        _system = new Dictionary<string, PropertyValue>(system ?? new Dictionary<string, PropertyValue>(), StringComparer.OrdinalIgnoreCase);
    }

    public bool TryGetSystem(string name, out PropertyValue value) => _system.TryGetValue(name, out value);

    public bool TryGetUser(string name, out PropertyValue value) => _user.TryGetValue(name, out value);

    internal FakeMessagePropertyReader With(IReadOnlyList<PropertyChange> changes)
    {
        var result = new FakeMessagePropertyReader(_user, _system);
        foreach (var change in changes)
        {
            var properties = change.IsSystem ? result._system : result._user;
            if (change.IsRemoval)
            {
                properties.Remove(change.Name);
            }
            else
            {
                properties[change.Name] = change.Value;
            }
        }

        return result;
    }
}

/// <summary>Knows the properties that a test gave to each message. Other messages have none.</summary>
public sealed class FakeMessagePropertyReaderFactory : IMessagePropertyReaderFactory
{
    private readonly ConcurrentDictionary<EncodedMessage, FakeMessagePropertyReader> _readers = new(ReferenceEqualityComparer.Instance);

    /// <summary>Runs before the broker gets a reader.</summary>
    public Action? Creating { get; set; }

    /// <summary>Sets the properties of a message and returns the message.</summary>
    public EncodedMessage SetProperties(EncodedMessage message, FakeMessagePropertyReader properties)
    {
        _readers[message] = properties;

        return message;
    }

    public FakeMessagePropertyReader Create(EncodedMessage message) =>
        _readers.TryGetValue(message, out var reader) ? reader : new FakeMessagePropertyReader();

    IMessagePropertyReader IMessagePropertyReaderFactory.Create(EncodedMessage message)
    {
        Creating?.Invoke();

        return Create(message);
    }
}

/// <summary>A call to <see cref="IMessageRewriter.Apply"/>.</summary>
public sealed record RecordedRewrite(EncodedMessage Original, IReadOnlyList<PropertyChange> Changes, EncodedMessage Result);

/// <summary>
/// Changes the properties that a <see cref="FakeMessagePropertyReaderFactory"/> knows. The new message has the bytes of the
/// original, because the fakes do not encode properties.
/// </summary>
public sealed class FakeMessageRewriter(FakeMessagePropertyReaderFactory properties) : IMessageRewriter
{
    private readonly Recording<RecordedRewrite> _rewrites = new();

    public IReadOnlyList<RecordedRewrite> Rewrites => _rewrites.ToSnapshot();

    public BrokerResult<EncodedMessage> Apply(EncodedMessage message, IReadOnlyList<PropertyChange> changes)
    {
        var copy = message.Chunks is { } chunks
            ? new ChunkedMessage(message.Bytes, message.Sections, chunks)
            : new EncodedMessage(message.Bytes, message.Sections);
        var result = properties.SetProperties(copy, properties.Create(message).With(changes));
        _rewrites.Add(new RecordedRewrite(message, [.. changes], result));

        return new BrokerResult<EncodedMessage>(default, result);
    }
}

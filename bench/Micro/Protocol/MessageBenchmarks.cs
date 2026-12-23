using BenchmarkDotNet.Attributes;
using Route127.Azure.Broker;
using Route127.Azure.Protocol;

namespace Route127.Bench.Micro.Protocol;

/// <summary>Turning the bytes from a sender into a stored message, and a stored message into the bytes for a receiver.</summary>
public class MessageBenchmarks
{
    private readonly byte[] _payload = SampleMessage.Encode();
    private readonly byte[] _payloadWithoutId = SampleMessage.Encode(hasId: false);
    private readonly byte[] _receivedPayload = SampleMessage.Encode(wasReceived: true);
    private readonly byte[] _buffer = new byte[1_024];
    private OutgoingDelivery _delivery;

    [GlobalSetup]
    public void CreateDelivery()
    {
        var enqueuedTime = DateTimeOffset.UnixEpoch.AddYears(56);
        _delivery = new OutgoingDelivery
        {
            Message = Decode().Message,
            LockToken = Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e"),
            LockedUntil = enqueuedTime.AddMinutes(1),
            SequenceNumber = 1_000,
            EnqueuedSequenceNumber = 1_000,
            EnqueuedTime = enqueuedTime,
        };
    }

    /// <summary>Allocates the stored copy of the message, so a part of the result is the message itself.</summary>
    [Benchmark]
    public EnqueueItem Decode() => Decode(_payload);

    /// <summary>Like <see cref="Decode()"/>, for a message that gets a new id.</summary>
    [Benchmark]
    public EnqueueItem DecodeWithoutId() => Decode(_payloadWithoutId);

    /// <summary>Like <see cref="Decode()"/>, for a message that was received and is sent again. The broker drops its own annotations.</summary>
    [Benchmark]
    public EnqueueItem DecodeReceived() => Decode(_receivedPayload);

    [Benchmark]
    public int EncodePrefix() => MessageEncoder.WritePrefix(_delivery, _buffer);

    private static EnqueueItem Decode(byte[] payload) => MessageDecoder.TryDecode(payload, addMissingId: true, out var item, out var error)
        ? item
        : throw new InvalidOperationException($"The sample message is refused: {error}");
}

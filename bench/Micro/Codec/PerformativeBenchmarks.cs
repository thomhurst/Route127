using BenchmarkDotNet.Attributes;
using Route127.Amqp;

namespace Route127.Bench.Micro.Codec;

/// <summary>The two performatives that every message needs: the transfer that carries it and the disposition that settles it.</summary>
public class PerformativeBenchmarks
{
    private readonly byte[] _deliveryTag = Guid.Parse("0f8fad5b-d9cb-469f-a165-70867728950e").ToByteArray();
    private readonly byte[] _message = SampleMessage.Encode();
    private readonly byte[] _buffer = new byte[256];
    private byte[] _transfer = [];
    private byte[] _disposition = [];

    [GlobalSetup]
    public void EncodeFrames()
    {
        _transfer = [.. _buffer.AsSpan(0, EncodeTransfer()), .. _message];
        _disposition = _buffer[..EncodeDisposition()];
    }

    [Benchmark]
    public int DecodeTransfer()
    {
        var transfer = AmqpTransfer.Decode(_transfer, out var payload);
        return (int)transfer.Handle + payload.Length;
    }

    [Benchmark]
    public int EncodeTransfer()
    {
        var writer = new AmqpWriter(_buffer);
        new AmqpTransfer { Handle = 1, DeliveryId = 1_000, DeliveryTag = _deliveryTag, MessageFormat = 0, Settled = false, Batchable = true }
            .WriteTo(ref writer);
        return (int)writer.BytesWritten;
    }

    [Benchmark]
    public uint DecodeDisposition()
    {
        var disposition = AmqpDisposition.Decode(_disposition);
        return disposition.First + (uint)disposition.State.Length;
    }

    [Benchmark]
    public int EncodeDisposition()
    {
        var writer = new AmqpWriter(_buffer);
        new AmqpDisposition { IsReceiver = true, First = 1_000, Settled = true, State = AmqpAccepted.Encoded }.WriteTo(ref writer);
        return (int)writer.BytesWritten;
    }
}

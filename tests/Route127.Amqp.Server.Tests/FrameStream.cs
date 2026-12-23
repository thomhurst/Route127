using System.Buffers;
using System.IO.Pipelines;
using Route127.Tests.Shared;

namespace Route127.Amqp.Server.Tests;

/// <summary>Reads what the server writes.</summary>
internal sealed class FrameStream(PipeReader input)
{
    // Only for a test that would otherwise hang. No test waits this long when it passes.
    private static TimeSpan HangLimit => TestWait.Limit;

    public async Task<byte[]> ReadBytesAsync(int count)
    {
        var result = await input.ReadAtLeastAsync(count).AsTask().WaitAsync(HangLimit);
        if (result.Buffer.Length < count)
        {
            throw new EndOfStreamException($"The server closed the transport after {result.Buffer.Length} of {count} bytes.");
        }

        var bytes = result.Buffer.Slice(0, count).ToArray();
        input.AdvanceTo(result.Buffer.GetPosition(count));
        return bytes;
    }

    public async Task<ReceivedFrame> ReadAsync()
    {
        var bytes = await ReadBytesAsync(FrameReader.HeaderSize);
        if (!FrameReader.TryRead(new ReadOnlySequence<byte>(bytes), int.MaxValue, out var header, out var problem) && header.Size == 0)
        {
            throw new InvalidDataException("The frame is incomplete.");
        }

        if (problem is not null || header.BodyOffset != FrameReader.HeaderSize)
        {
            throw new InvalidDataException(problem ?? "Unexpected extended header.");
        }

        return new ReceivedFrame(header.Type, header.Channel, header.BodyLength == 0 ? [] : await ReadBytesAsync(header.BodyLength));
    }

    public async Task<ReceivedFrame> ReadAsync(ulong code)
    {
        var frame = await ReadAsync();
        return frame.Code == code
            ? frame
            : throw new InvalidDataException($"Expected 0x{code:x} but received 0x{frame.Code:x}{(frame.Code is AmqpDescriptor.Close or AmqpDescriptor.End ? $" with {frame.Condition}: {frame.Description}" : null)}.");
    }

    /// <summary>Returns the number of bytes that the server still sent before it closed the transport.</summary>
    public async Task<long> ReadToEndAsync()
    {
        var result = await input.ReadAtLeastAsync(int.MaxValue).AsTask().WaitAsync(HangLimit);
        input.AdvanceTo(result.Buffer.End);
        return result.Buffer.Length;
    }
}

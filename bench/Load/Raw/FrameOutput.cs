using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Runtime.InteropServices;
using Route127.Amqp;

namespace Route127.Bench.Load.Raw;

/// <summary>
/// Collects the frames of one connection and writes them in the background. Frames that are added while a write runs go
/// out together in the next one, as in the SDK's library.
/// </summary>
/// <remarks>
/// It has no limit of its own. The messages in flight limit what can wait here.
/// </remarks>
/// <param name="onFailed">Called once when writing fails, without the lock.</param>
internal sealed class FrameOutput(PipeWriter output, Action<Exception> onFailed)
{
    public const int FrameHeaderSize = 8;

    private const byte AmqpFrame = 0;
    private const byte SaslFrame = 1;

    private ArrayBufferWriter<byte> _queued = new(64 * 1_024);
    private ArrayBufferWriter<byte> _written = new(64 * 1_024);
    private Task _writing = Task.CompletedTask;
    private bool _isWriting;

    /// <summary>Guards the order of the frames. The same thread can take it again, so a caller can add a frame under it.</summary>
    public Lock Lock { get; } = new();

    public void AppendBytes(ReadOnlySpan<byte> bytes)
    {
        lock (Lock)
        {
            _queued.Write(bytes);
            StartWriting();
        }
    }

    public void AppendSasl<T>(scoped in T performative)
        where T : IAmqpPerformative, allows ref struct => Append(SaslFrame, performative, default, default);

    /// <summary>Adds a frame on channel 0. The payload is in two parts, so that a caller can put bytes before a message body.</summary>
    public void Append<T>(scoped in T performative, ReadOnlySpan<byte> payload = default, ReadOnlySpan<byte> morePayload = default)
        where T : IAmqpPerformative, allows ref struct => Append(AmqpFrame, performative, payload, morePayload);

    /// <summary>Adds a frame without a body, which only shows that the client is alive.</summary>
    public void AppendHeartbeat() => AppendBytes([0, 0, 0, FrameHeaderSize, FrameHeaderSize / 4, AmqpFrame, 0, 0]);

    /// <summary>Waits until everything that was added has been written, or writing has failed.</summary>
    public Task WaitUntilWrittenAsync()
    {
        lock (Lock)
        {
            return _writing;
        }
    }

    private void Append<T>(byte type, scoped in T performative, ReadOnlySpan<byte> payload, ReadOnlySpan<byte> morePayload)
        where T : IAmqpPerformative, allows ref struct
    {
        lock (Lock)
        {
            var start = _queued.WrittenCount;
            _queued.GetSpan(FrameHeaderSize);
            _queued.Advance(FrameHeaderSize);
            var writer = new AmqpWriter(_queued);
            try
            {
                performative.WriteTo(ref writer);
                writer.Flush();
            }
            finally
            {
                writer.Dispose();
            }

            _queued.Write(payload);
            _queued.Write(morePayload);

            // The size is only known now. The memory belongs to this class until the frame is written.
            var frame = MemoryMarshal.AsMemory(_queued.WrittenMemory)[start..].Span;
            BinaryPrimitives.WriteInt32BigEndian(frame, frame.Length);
            frame[4] = FrameHeaderSize / 4;
            frame[5] = type;
            frame[6] = 0;
            frame[7] = 0;
            StartWriting();
        }
    }

    private void StartWriting()
    {
        if (!_isWriting)
        {
            _isWriting = true;
            _writing = Task.Run(WriteAsync);
        }
    }

    private async Task WriteAsync()
    {
        try
        {
            while (true)
            {
                lock (Lock)
                {
                    if (_queued.WrittenCount == 0)
                    {
                        _isWriting = false;
                        return;
                    }

                    (_queued, _written) = (_written, _queued);
                }

                var result = await output.WriteAsync(_written.WrittenMemory);
                _written.ResetWrittenCount();
                if (result.IsCompleted)
                {
                    throw new IOException("The server closed the connection.");
                }
            }
        }
        catch (Exception exception)
        {
            // Stays in the writing state, so that no later frame starts another write.
            onFailed(exception);
        }
    }
}

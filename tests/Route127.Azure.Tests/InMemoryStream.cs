using System.Buffers;
using System.IO.Pipelines;

namespace Route127.Azure.Tests;

/// <summary>One end of a connection in memory. Disposing it loses the connection for both ends.</summary>
internal sealed class InMemoryStream : Stream
{
    private readonly PipeReader _input;
    private readonly PipeWriter _output;
    private long _bytesRead;

    private InMemoryStream(PipeReader input, PipeWriter output)
    {
        _input = input;
        _output = output;
    }

    /// <summary>The bytes that this end has taken from the connection.</summary>
    public long BytesRead => Volatile.Read(ref _bytesRead);

    public override bool CanRead => true;

    public override bool CanWrite => true;

    public override bool CanSeek => false;

    public override long Length => throw new NotSupportedException();

    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    /// <summary>Creates both ends. A write waits while the other end has this many unread bytes. Zero means no limit.</summary>
    public static (InMemoryStream Client, InMemoryStream Server) CreatePair(long toServerLimit, long toClientLimit)
    {
        var toServer = new Pipe(new PipeOptions(pauseWriterThreshold: toServerLimit, resumeWriterThreshold: toServerLimit));
        var toClient = new Pipe(new PipeOptions(pauseWriterThreshold: toClientLimit, resumeWriterThreshold: toClientLimit));

        return (new InMemoryStream(toClient.Reader, toServer.Writer), new InMemoryStream(toServer.Reader, toClient.Writer));
    }

    /// <summary>Makes every write of the other end fail. The other direction stays open.</summary>
    public void RefuseWrites() => _input.Complete();

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var result = await _input.ReadAsync(cancellationToken);
        if (result.IsCanceled)
        {
            throw new IOException("The connection was closed at this end.");
        }

        var bytes = result.Buffer.Slice(0, Math.Min(result.Buffer.Length, buffer.Length));
        var count = (int)bytes.Length;
        bytes.CopyTo(buffer.Span);
        _input.AdvanceTo(bytes.End);
        Interlocked.Add(ref _bytesRead, count);
        return count;
    }

    public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        var result = await _output.WriteAsync(buffer, cancellationToken);
        if (result.IsCompleted || result.IsCanceled)
        {
            throw new IOException("The connection was lost.");
        }
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override Task FlushAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public override void Flush()
    {
    }

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            _input.CancelPendingRead();
            _output.CancelPendingFlush();
            _output.Complete();
            _input.Complete();
        }

        base.Dispose(disposing);
    }
}

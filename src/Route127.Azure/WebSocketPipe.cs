using System.Buffers;
using System.IO.Pipelines;
using System.Net.WebSockets;
using Microsoft.AspNetCore.Connections;

namespace Route127.Azure;

/// <summary>
/// Lets the AMQP engine use an open WebSocket like a TCP connection. The borders of received messages have no meaning, and
/// each flush of <see cref="Output"/> becomes one binary message.
/// </summary>
/// <remarks>
/// <para>
/// <c>WebSocketStream</c> with <c>PipeReader.Create</c> and <c>PipeWriter.Create</c> cannot do this. The engine wakes its read
/// loop with <see cref="PipeReader.CancelPendingRead"/>, which would cancel the receive and so abort the WebSocket. A flush of
/// several segments would become several messages, and text would pass as data.
/// </para>
/// <para>
/// The engine must have stopped using both pipes before <see cref="DisposeAsync"/>, which closes the WebSocket.
/// </para>
/// </remarks>
internal sealed class WebSocketPipe : IDuplexPipe, IAsyncDisposable
{
    private const int DiscardBufferSize = 1024;

    private static readonly TimeSpan CloseLimit = TimeSpan.FromSeconds(2);

    private readonly WebSocket _webSocket;
    private readonly TimeProvider _connectionTime;

    // The default thresholds: receiving stops while 64 KB wait that the engine has not looked at.
    private readonly Pipe _received;

    // A flush waits until its bytes are sent, so the next one cannot join its message. The inline scheduler sends on the
    // thread that flushes.
    private readonly Pipe _toSend = new(new PipeOptions(
        readerScheduler: PipeScheduler.Inline,
        writerScheduler: InlineFallbackScheduler.Instance,
        pauseWriterThreshold: 1,
        resumeWriterThreshold: 1,
        useSynchronizationContext: false));

    // Ends the pending operations. Cancelling an operation of a WebSocket also aborts the WebSocket.
    private readonly CancellationTokenSource _abort = new();
    private readonly Task _receiving;
    private readonly Task _sending;

    private volatile bool _hasReceivedText;
    private bool _isDisposed;

    /// <summary>Starts to receive and send.</summary>
    /// <param name="webSocket">An open WebSocket. This object disposes it.</param>
    /// <param name="connectionTime">The connection clock, not the broker clock. It limits the wait for the end of the connection.</param>
    /// <param name="engineScheduler">Runs the engine when it can read. Null for the thread pool. Tests pass their own.</param>
    public WebSocketPipe(WebSocket webSocket, TimeProvider connectionTime, PipeScheduler? engineScheduler = null)
    {
        // The engine can wake its read loop under a lock, so that never runs inline. The engine finds a read loop that got lost.
        _received = new Pipe(new PipeOptions(
            readerScheduler: engineScheduler ?? PipeScheduler.ThreadPool,
            writerScheduler: InlineFallbackScheduler.Instance,
            useSynchronizationContext: false));
        _webSocket = webSocket;
        _connectionTime = connectionTime;
        _sending = SendAsync();
        _receiving = ReceiveAsync();
    }

    public PipeReader Input => _received.Reader;

    public PipeWriter Output => _toSend.Writer;

    /// <summary>
    /// Sends what is left and a close message, and waits for the client's. Aborts the WebSocket when that takes more than
    /// 2 seconds. Nothing runs any more when this completes.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (_isDisposed)
        {
            return;
        }

        _isDisposed = true;
        await using (_connectionTime.CreateTimer(static abort => Abort((CancellationTokenSource)abort!), _abort, CloseLimit, Timeout.InfiniteTimeSpan).ConfigureAwait(false))
        {
            await _received.Reader.CompleteAsync().ConfigureAwait(false);
            await _toSend.Writer.CompleteAsync().ConfigureAwait(false);

            // Only now, because a WebSocket allows one send at a time.
            await _sending.ConfigureAwait(false);
            await SendCloseAsync().ConfigureAwait(false);
            await _receiving.ConfigureAwait(false);
        }

        _webSocket.Dispose();
        _abort.Dispose();
    }

    /// <summary>The callback of a timer. An exception would end the process.</summary>
    private static void Abort(CancellationTokenSource source)
    {
        try
        {
            source.Cancel();
        }
        catch (Exception exception) when (exception is OutOfMemoryException
            || (exception is AggregateException all && all.InnerExceptions.All(static inner => inner is OutOfMemoryException)))
        {
            // The source is cancelled in any case, so what starts later ends at once.
        }
    }

    private async Task ReceiveAsync()
    {
        ConnectionResetException? failure = null;
        var isClosed = false;
        try
        {
            isClosed = await ReceiveDataAsync().ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            // The .NET Service Bus client closes with an empty status, which .NET sends as the invalid code 1005. The
            // WebSocket has then answered with an error and is closed, but the client did nothing unusual.
            isClosed = _webSocket.State == WebSocketState.Closed;
            if (!isClosed)
            {
                // The type that Kestrel uses for a lost TCP connection.
                failure = new ConnectionResetException("The WebSocket connection was lost.", exception);
                _abort.Cancel();
            }
        }

        await _received.Writer.CompleteAsync(failure).ConfigureAwait(false);
        if (failure is null && !isClosed)
        {
            await DiscardUntilCloseAsync().ConfigureAwait(false);
        }
    }

    /// <summary>Passes data to the engine. Returns true when the client has closed, and false when no more data is wanted.</summary>
    private async Task<bool> ReceiveDataAsync()
    {
        var writer = _received.Writer;
        while (true)
        {
            var message = await _webSocket.ReceiveAsync(writer.GetMemory(), _abort.Token).ConfigureAwait(false);
            switch (message.MessageType)
            {
                case WebSocketMessageType.Close:
                    return true;
                case WebSocketMessageType.Text:
                    // The engine sees the end of its input and stops. DisposeAsync then sends the reason.
                    _hasReceivedText = true;
                    return false;
            }

            if (message.Count == 0)
            {
                continue;
            }

            writer.Advance(message.Count);
            var flush = await writer.FlushAsync().ConfigureAwait(false);
            if (flush.IsCompleted)
            {
                return false;
            }
        }
    }

    /// <summary>Reads on without the engine, because the client's close message comes after everything it has sent before.</summary>
    private async Task DiscardUntilCloseAsync()
    {
        var buffer = ArrayPool<byte>.Shared.Rent(DiscardBufferSize);
        try
        {
            while ((await _webSocket.ReceiveAsync(buffer.AsMemory(), _abort.Token).ConfigureAwait(false)).MessageType != WebSocketMessageType.Close)
            {
            }
        }
        catch (Exception)
        {
            // The connection is lost or the time is over. The engine has already stopped.
            _abort.Cancel();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private async Task SendAsync()
    {
        var reader = _toSend.Reader;
        try
        {
            while (true)
            {
                var result = await reader.ReadAsync().ConfigureAwait(false);
                if (!result.Buffer.IsEmpty)
                {
                    await SendMessageAsync(result.Buffer).ConfigureAwait(false);
                }

                reader.AdvanceTo(result.Buffer.End);
                if (result.IsCompleted)
                {
                    break;
                }
            }
        }
        catch (Exception)
        {
            // The connection is lost. This also ends the receive, which tells the engine.
            _abort.Cancel();
        }

        // The next flush of the engine reports that the client is gone, as with TCP.
        await reader.CompleteAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Sends a message in a single frame. The Java client ignores the data of continuation frames, so a message of several
    /// segments is copied together first:
    /// https://github.com/Azure/qpid-proton-j-extensions/blob/6c406cd54183ef658ecb0a76148b08c753590d61/src/main/java/com/microsoft/azure/proton/transport/ws/impl/WebSocketImpl.java#L250-L258
    /// </summary>
    private async ValueTask SendMessageAsync(ReadOnlySequence<byte> message)
    {
        if (message.IsSingleSegment)
        {
            await _webSocket.SendAsync(message.First, WebSocketMessageType.Binary, endOfMessage: true, _abort.Token).ConfigureAwait(false);
            return;
        }

        var length = (int)message.Length;
        var buffer = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            message.CopyTo(buffer);
            await _webSocket.SendAsync(buffer.AsMemory(0, length), WebSocketMessageType.Binary, endOfMessage: true, _abort.Token).ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private async Task SendCloseAsync()
    {
        if (_webSocket.State is not (WebSocketState.Open or WebSocketState.CloseReceived))
        {
            return;
        }

        var status = _hasReceivedText ? WebSocketCloseStatus.InvalidMessageType : WebSocketCloseStatus.NormalClosure;
        try
        {
            await _webSocket.CloseOutputAsync(status, statusDescription: null, _abort.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The connection is lost or the time is over.
            _abort.Cancel();
        }
    }
}

using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Text;
using Route127.Amqp;

namespace Route127.Bench.Load.Raw;

/// <summary>The bytes from and to a server.</summary>
/// <param name="Close">Releases the transport after both pipes were completed.</param>
internal sealed record RawTransport(IDuplexPipe Pipe, Func<ValueTask> Close);

/// <summary>
/// A small AMQP client with one AMQP session, one sending link and one receiving link. It does only what the load needs, so
/// that it uses much less CPU time for each message than the SDK. It uses the codec of the server, but none of its engine.
/// </summary>
internal sealed class RawConnection : ILoadConnection
{
    /// <summary>The largest frame that this client accepts and sends. Enough for a message of the largest standard size.</summary>
    public const int MaxFrameSize = 256 * 1_024;

    /// <summary>More than the source or the target of a link needs, apart from the address.</summary>
    public const int TerminusOverhead = 64;

    private const uint SenderHandle = 0;
    private const uint ReceiverHandle = 1;

    /// <summary>How long opening and closing can take. Only to end a run that hangs, because a busy machine can be slow.</summary>
    private static readonly TimeSpan Limit = TimeSpan.FromMinutes(5);

    private readonly RawTransport _transport;
    private readonly FrameOutput _output;
    private readonly CancellationTokenSource _closed = new();
    private readonly TaskCompletionSource _failed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    // Set when the connection is open.
    private RawSession _session = null!;
    private RawSender _sender = null!;
    private Task _reading = Task.CompletedTask;

    private RawReceiver? _receiver;
    private uint? _remoteSenderHandle;
    private uint? _remoteReceiverHandle;
    private byte[] _frame = [];
    private volatile bool _isClosing;

    /// <summary>For frames that only make sense when this client receives.</summary>
    private RawReceiver Receiver =>
        _receiver ?? throw new InvalidDataException("The server sent a frame for a receiving link that this client did not open.");

    private RawConnection(RawTransport transport)
    {
        _transport = transport;
        _output = new FrameOutput(transport.Pipe.Output, Fail);
    }

    /// <summary>Opens a connection and an AMQP session. The links open when they are first used.</summary>
    public static async Task<RawConnection> OpenAsync(RawTransport transport, string hostname, CancellationToken cancellationToken)
    {
        var connection = new RawConnection(transport);
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(Limit);
        try
        {
            await connection.OpenAsync(hostname, limit.Token);
            return connection;
        }
        catch (Exception exception)
        {
            await connection.ReleaseAsync();
            if (exception is OperationCanceledException && !cancellationToken.IsCancellationRequested)
            {
                throw new TimeoutException($"The server did not open an AMQP connection within {Limit.TotalSeconds:0} seconds.", exception);
            }

            throw;
        }
    }

    public Task SendAsync(string entity, IReadOnlyList<LoadMessage> messages, CancellationToken cancellationToken) =>
        messages is [{ SessionId: null } message]
            ? _sender.SendAsync(entity, message.Body).WaitAsync(cancellationToken)
            : Task.FromException(new NotSupportedException("The raw client sends neither batches nor messages for sessions."));

    /// <summary>
    /// Receives with one link. The memory that <paramref name="onReceived"/> gets is only valid during the call. The calls
    /// come from the read loop of the connection.
    /// </summary>
    public async Task ReceiveAsync(ReceiveRequest request, Action<ReadOnlyMemory<byte>> onReceived, CancellationToken cancellationToken)
    {
        if (request.Subscription is not null || request.Style is not (ReceiveStyle.ReceiveAndDelete or ReceiveStyle.PeekLock))
        {
            throw new NotSupportedException("The raw client receives only from a queue, without a processor.");
        }

        var receiver = new RawReceiver(
            _output, _session, ReceiverHandle, request.Entity, request.Style == ReceiveStyle.PeekLock, request.Concurrency, onReceived);
        if (Interlocked.CompareExchange(ref _receiver, receiver, null) is not null)
        {
            throw new InvalidOperationException("A connection can receive only once.");
        }

        receiver.Start();
        try
        {
            await _failed.Task.WaitAsync(cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            receiver.Stop();
        }
    }

    public async ValueTask DisposeAsync()
    {
        _isClosing = true;
        _output.Append(new AmqpClose());
        try
        {
            // The server answers with a close frame of its own, or ends the transport.
            await _reading.WaitAsync(Limit);
        }
        catch (TimeoutException)
        {
            // Releasing the transport ends the read loop.
        }

        await ReleaseAsync();
    }

    private async ValueTask ReleaseAsync()
    {
        _isClosing = true;
        await _closed.CancelAsync();
        Fail(new ObjectDisposedException(nameof(RawConnection)));

        // A server that reads nothing would block the writer. Without a reader, its flush ends.
        _transport.Pipe.Output.CancelPendingFlush();
        _transport.Pipe.Input.CancelPendingRead();
        await _reading;
        await _transport.Close();
        await _output.WaitUntilWrittenAsync();
        _closed.Dispose();
    }

    private async Task OpenAsync(string hostname, CancellationToken cancellationToken)
    {
        // The mechanism of the .NET SDK. Route127 accepts everybody, so there is no token to send to $cbs.
        _output.AppendBytes("AMQP\x03\x01\x00\x00"u8);
        await ReadProtocolHeaderAsync("AMQP\x03\x01\x00\x00"u8.ToArray(), cancellationToken);
        await ReadFrameAsync(AmqpDescriptor.SaslMechanisms, cancellationToken);
        _output.AppendSasl(new SaslInit { Mechanism = "MSSBCBS"u8 });
        if (SaslOutcome.Decode(await ReadFrameAsync(AmqpDescriptor.SaslOutcome, cancellationToken)).Code is not 0 and var code)
        {
            throw new InvalidDataException($"The server refused the SASL mechanism MSSBCBS with code {code}.");
        }

        _output.AppendBytes("AMQP\x00\x01\x00\x00"u8);
        _output.Append(new AmqpOpen
        {
            ContainerId = Encoding.UTF8.GetBytes($"route127-bench-{Guid.NewGuid():N}"),
            Hostname = Encoding.UTF8.GetBytes(hostname).AsSpan(),
            MaxFrameSize = MaxFrameSize,
            ChannelMax = 0,
        });
        _output.Append(new AmqpBegin
        {
            NextOutgoingId = RawSession.InitialOutgoingId,
            IncomingWindow = RawSession.Window,
            OutgoingWindow = RawSession.Window,
            HandleMax = ReceiverHandle,
        });

        await ReadProtocolHeaderAsync("AMQP\x00\x01\x00\x00"u8.ToArray(), cancellationToken);
        Begin(
            await ReadFrameAsync(AmqpDescriptor.Open, cancellationToken),
            await ReadFrameAsync(AmqpDescriptor.Begin, cancellationToken));
        _reading = Task.Run(ReadAsync, CancellationToken.None);
    }

    private void Begin(byte[] openFrame, byte[] beginFrame)
    {
        var open = AmqpOpen.Decode(openFrame);
        var begin = AmqpBegin.Decode(beginFrame);
        _session = new RawSession(open.MaxFrameSize, begin.NextOutgoingId, begin.IncomingWindow);
        _sender = new RawSender(_output, _session, SenderHandle);
        if (open.IdleTimeOut is > 0 and { } idleTimeOut)
        {
            _ = SendHeartbeatsAsync(TimeSpan.FromMilliseconds(idleTimeOut / 2.0));
        }
    }

    /// <summary>A slow open loop can be silent for longer than the server allows.</summary>
    private async Task SendHeartbeatsAsync(TimeSpan interval)
    {
        try
        {
            var closed = _closed.Token;
            while (true)
            {
                await Task.Delay(interval, closed);
                _output.AppendHeartbeat();
            }
        }
        catch (OperationCanceledException)
        {
        }
    }

    private async Task ReadProtocolHeaderAsync(byte[] expected, CancellationToken cancellationToken)
    {
        var header = await ReadExactlyAsync(expected.Length, cancellationToken);
        if (!header.AsSpan().SequenceEqual(expected))
        {
            throw new InvalidDataException($"The server answered the protocol header {Convert.ToHexString(expected)} with {Convert.ToHexString(header)}.");
        }
    }

    /// <summary>Reads the next frame while the connection opens, and returns its body.</summary>
    private async Task<byte[]> ReadFrameAsync(ulong expected, CancellationToken cancellationToken)
    {
        var header = await ReadExactlyAsync(FrameOutput.FrameHeaderSize, cancellationToken);
        var body = await ReadExactlyAsync(GetFrameSize(header) - header.Length, cancellationToken);
        var bodyOffset = header[4] * 4 - header.Length;
        body = body[bodyOffset..];
        var descriptor = AmqpDescriptor.Peek(body).Code;
        return descriptor == expected ? body
            : descriptor == AmqpDescriptor.Close ? throw RawAmqpException.Create("The server closed the connection", AmqpClose.Decode(body).Error)
            : throw new InvalidDataException($"The server sent the performative 0x{descriptor:x} instead of 0x{expected:x}.");
    }

    private async Task<byte[]> ReadExactlyAsync(int count, CancellationToken cancellationToken)
    {
        var input = _transport.Pipe.Input;
        if (count == 0)
        {
            return [];
        }

        var result = await input.ReadAtLeastAsync(count, cancellationToken);
        if (result.Buffer.Length < count)
        {
            throw new IOException("The server ended the connection while it was opened.");
        }

        var bytes = result.Buffer.Slice(0, count);
        var copy = bytes.ToArray();
        input.AdvanceTo(bytes.End);
        return copy;
    }

    private static int GetFrameSize(ReadOnlySpan<byte> header)
    {
        var size = BinaryPrimitives.ReadUInt32BigEndian(header);
        return size is >= FrameOutput.FrameHeaderSize and <= MaxFrameSize
            ? (int)size
            : throw new InvalidDataException($"The server sent a frame of {size} bytes.");
    }

    private async Task ReadAsync()
    {
        var input = _transport.Pipe.Input;
        try
        {
            var isOpen = true;
            while (isOpen)
            {
                var result = await input.ReadAsync();
                _receiver?.OnRead();
                var buffer = result.Buffer;
                while (isOpen && TryReadFrame(ref buffer, out var body))
                {
                    isOpen = OnFrame(body);
                }

                input.AdvanceTo(buffer.Start, buffer.End);
                if (result.IsCompleted || (result.IsCanceled && _isClosing))
                {
                    break;
                }
            }

            throw new IOException("The server ended the connection.");
        }
        catch (Exception exception)
        {
            Fail(exception);
        }
    }

    /// <summary>Finds the body of the next frame, and copies it only when it is in several pieces.</summary>
    private bool TryReadFrame(ref ReadOnlySequence<byte> buffer, out ReadOnlyMemory<byte> body)
    {
        body = default;
        if (buffer.Length < FrameOutput.FrameHeaderSize)
        {
            return false;
        }

        Span<byte> header = stackalloc byte[FrameOutput.FrameHeaderSize];
        buffer.Slice(0, header.Length).CopyTo(header);
        var size = GetFrameSize(header);
        if (buffer.Length < size)
        {
            return false;
        }

        var frame = buffer.Slice(header[4] * 4, buffer.GetPosition(size));
        if (frame.IsSingleSegment)
        {
            body = frame.First;
        }
        else
        {
            if (_frame.Length < frame.Length)
            {
                _frame = new byte[MaxFrameSize];
            }

            frame.CopyTo(_frame);
            body = _frame.AsMemory(0, (int)frame.Length);
        }

        buffer = buffer.Slice(size);
        return true;
    }

    /// <summary>Returns false after the last frame of the connection.</summary>
    private bool OnFrame(ReadOnlyMemory<byte> frame)
    {
        var body = frame.Span;
        if (body.IsEmpty)
        {
            // A heartbeat.
            return true;
        }

        switch (AmqpDescriptor.Peek(body).Code)
        {
            case AmqpDescriptor.Transfer:
                var transfer = AmqpTransfer.Decode(body, out var payload);
                _session.NextIncomingId = unchecked(_session.NextIncomingId + 1);
                Receiver.OnTransfer(transfer, frame[^payload.Length..]);
                return true;
            case AmqpDescriptor.Disposition:
                OnDisposition(AmqpDisposition.Decode(body));
                return true;
            case AmqpDescriptor.Flow:
                OnFlow(AmqpFlow.Decode(body));
                return true;
            case AmqpDescriptor.Attach:
                OnAttach(AmqpAttach.Decode(body));
                return true;
            case AmqpDescriptor.Detach:
                OnDetach(AmqpDetach.Decode(body));
                return true;
            case AmqpDescriptor.End:
                throw RawAmqpException.Create("The server ended the AMQP session", AmqpEnd.Decode(body).Error);
            case AmqpDescriptor.Close when _isClosing:
                return false;
            case AmqpDescriptor.Close:
                throw RawAmqpException.Create("The server closed the connection", AmqpClose.Decode(body).Error);
            case var unexpected:
                throw new InvalidDataException($"The server sent the unexpected performative 0x{unexpected:x}.");
        }
    }

    private void OnDisposition(in AmqpDisposition disposition)
    {
        var last = disposition.Last ?? disposition.First;
        if (disposition.IsReceiver)
        {
            _sender.OnDisposition(disposition.First, last, disposition.State);
        }
        else
        {
            Receiver.OnDisposition(disposition.First, last, disposition.State);
        }
    }

    private void OnFlow(in AmqpFlow flow)
    {
        _sender.OnFlow(flow, isForLink: flow.Handle is { } handle && handle == _remoteSenderHandle);
        if (flow.Echo)
        {
            lock (_output.Lock)
            {
                _output.Append(new AmqpFlow
                {
                    NextIncomingId = _session.NextIncomingId,
                    IncomingWindow = RawSession.Window,
                    NextOutgoingId = _session.NextOutgoingId,
                    OutgoingWindow = RawSession.Window,
                });
            }
        }
    }

    /// <summary>Remembers which handles the server chose. It says why it refused a link in the detach frame that follows.</summary>
    private void OnAttach(in AmqpAttach attach)
    {
        if (attach.IsReceiver)
        {
            _remoteSenderHandle = attach.Handle;
        }
        else
        {
            _remoteReceiverHandle = attach.Handle;
            Receiver.OnAttached(attach.InitialDeliveryCount ?? 0);
        }
    }

    private void OnDetach(in AmqpDetach detach)
    {
        if (detach.Handle != _remoteReceiverHandle || !Receiver.IsStopped)
        {
            throw RawAmqpException.Create("The server closed a link", detach.Error);
        }
    }

    /// <summary>Ends every operation with the first error of the connection.</summary>
    private void Fail(Exception exception)
    {
        _failed.TrySetException(exception);

        // Marks the error as observed, because it can come when nothing waits for it.
        _ = _failed.Task.Exception;
        _sender?.Fail(exception);
    }
}

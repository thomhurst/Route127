using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using System.IO.Pipelines;
using System.Text;
using Microsoft.Extensions.Logging;

namespace Route127.Amqp.Server;

/// <summary>Runs one connection: the read loop, the protocol state, the sessions and the timer.</summary>
/// <remarks>
/// The state belongs to the read loop, except for the fields that the timer and other threads use to wake it. The read loop
/// never waits for a handler. It waits only for the client, or for the client to read our answers.
/// </remarks>
internal sealed partial class AmqpConnection
{
    /// <summary>The largest frame that we accept.</summary>
    public const int MaxFrameSize = 262_144;

    /// <summary>The highest channel that we accept. It also limits the number of sessions.</summary>
    public const ushort ChannelMax = 4999;

    /// <summary>
    /// The most links that all sessions of a connection can have together. Enough for a request and a response link in every
    /// session, because the .NET SDK opens a session for each sender, receiver or pair.
    /// </summary>
    public const int MaxLinks = 2 * (ChannelMax + 1);

    /// <summary>
    /// The most attaches that can wait for the resolver. <see cref="MaxLinks"/> does not limit them, because an attach still
    /// waits after its link has ended, until the resolver has reacted to the cancellation.
    /// </summary>
    public const int MaxPendingAttaches = MaxLinks;

    /// <summary>The idle timeout that we announce.</summary>
    public static readonly TimeSpan IdleTimeout = TimeSpan.FromSeconds(120);

    /// <summary>
    /// How long the client may be silent. Longer than announced, because the Python SDK sends heartbeats only while the
    /// application uses the connection.
    /// </summary>
    public static readonly TimeSpan ReceiveLimit = 2 * IdleTimeout;

    /// <summary>How long the client has to answer our close frame, and to read what is left.</summary>
    public static readonly TimeSpan CloseLimit = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The shortest idle timeout of a client that we support, in milliseconds. The same as the default of Microsoft's AMQP
    /// library. Without a minimum, a client could make us send an empty frame every millisecond.
    /// </summary>
    public const uint MinClientIdleTimeout = 5_000;

    private const int ProtocolHeaderSize = 8;

    // A descriptor in its longest numeric form: the constructor, the type and 8 bytes.
    private const int MaxDescriptorSize = 10;

    private const string OutOfMemoryText = "The server ran out of memory.";

    // How long the timer waits when its callback had no memory, or when the read loop could not be woken.
    private static readonly TimeSpan TimerRetryDelay = TimeSpan.FromSeconds(1);

    // The longest name in DNS. A longer one is not worth its memory.
    private const int MaxHostNameLength = 255;

    private readonly PipeReader _input;
    private readonly PipeWriter _output;
    private readonly TimeProvider _clock;
    private readonly ILogger _logger;
    private readonly AsyncSignal _wake;
    private readonly PipeWait<ReadResult> _reads;

    // The work for the read loop, and whether more is refused. Guarded by _workLock.
    private readonly Lock _workLock = new();
    private ReadLoopWork? _firstWork;
    private ReadLoopWork? _lastWork;
    private bool _isWorkRefused;

    // Null for a session that was refused, until the client's end frame arrives.
    private readonly Dictionary<ushort, AmqpSession?> _sessions = [];

    private Phase _phase;
    private ushort _channelMax = ChannelMax;

    // Bytes that were received and are not processed yet.
    private long _unprocessed;

    // The timer. Guarded by _timerLock, except for the timestamp of the last read.
    private readonly Lock _timerLock = new();
    private ITimer? _timer;
    private TimeSpan _heartbeatInterval;
    private long? _closingSince;
    private bool _isTimerStopped;
    private bool _isFinishing;
    private long _lastReceived;

    // Reasons to wake the read loop.
    private volatile bool _isShutdownRequested;
    private volatile bool _isClientSilent;
    private volatile bool _isCloseLimitReached;
    private volatile bool _hasSessionOutOfMemory;

    // Whether there was no memory to wake the read loop. The timer then does it.
    private volatile bool _isWakeLost;

    public AmqpConnection(AmqpConnectionHost host, IDuplexPipe transport, ConnectionInfo info)
    {
        Host = host;
        Info = info;
        _input = transport.Input;
        _output = transport.Output;
        _clock = host.ConnectionClock;
        _logger = host.Logger;
        _wake = new AsyncSignal(host.WakeQueue);
        _reads = PipeWait.ForReads(_input, host.WakeQueue);
        _lastReceived = _clock.GetTimestamp();
        Outbox = new ConnectionOutbox(_clock, host.Memory, Wake, _logger, info.ConnectionId, host.WriterQueue);
        Memory = new ConnectionMemory(host.SharedMemory);
    }

    private enum Phase
    {
        /// <summary>Waits for the first protocol header.</summary>
        Header,

        /// <summary>Waits for the client's choice of a SASL mechanism.</summary>
        Sasl,

        /// <summary>Waits for the AMQP header after SASL.</summary>
        HeaderAfterSasl,

        /// <summary>Waits for the open frame.</summary>
        Open,

        /// <summary>In use.</summary>
        Opened,

        /// <summary>We have sent a close frame and wait for the client's.</summary>
        Closing,

        /// <summary>Nothing more is read.</summary>
        Ended,
    }

    public AmqpConnectionHost Host { get; }

    public ConnectionInfo Info { get; }

    /// <summary>
    /// The host name from the client's open frame. Null before that frame, and when it has none or one that is too long. Used
    /// only by the read loop.
    /// </summary>
    public string? HostName { get; private set; }

    public ConnectionOutbox Outbox { get; }

    /// <summary>Counts what the client makes the engine keep.</summary>
    public ConnectionMemory Memory { get; }

    /// <summary>The links of all sessions, with those that wait for the client's detach. Used only by the read loop.</summary>
    public int LinkCount { get; set; }

    /// <summary>
    /// The attaches that wait for the resolver, with those whose links have ended meanwhile. The connection does not finish
    /// before all of them have an answer, so that no endpoint is left over. Used only by the read loop.
    /// </summary>
    public int PendingAttaches { get; set; }

    public async Task RunAsync(CancellationToken ct)
    {
        LogStarted(Info.ConnectionId, Info.RemoteEndPoint);
        var writer = Outbox.RunWriterAsync(_output);
        lock (_timerLock)
        {
            _timer = _clock.CreateTimer(static state => ((AmqpConnection)state!).OnTimer(), this, ReceiveLimit, Timeout.InfiniteTimeSpan);
        }

        await using (ct.UnsafeRegister(static state => ((AmqpConnection)state!).RequestShutdown(), this).ConfigureAwait(false))
        {
            try
            {
                await ReadAsync().ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                LogFailed(exception, Info.ConnectionId);
            }

            EndSessions();
        }

        // The writer gets the same time as the client's answer to write what is left.
        StartCloseLimit();
        Outbox.Complete();

        // No link can wait after that.
        Host.SharedMemory.RemoveWaiting(Outbox);
        if (await writer.ConfigureAwait(false) is { } failure)
        {
            LogTransportFailed(failure, Info.ConnectionId);
        }

        // Before the timer stops, because that makes up for a wake that was lost.
        await FinishWorkAsync().ConfigureAwait(false);
        lock (_timerLock)
        {
            _isTimerStopped = true;
        }

        await _timer.DisposeAsync().ConfigureAwait(false);
        try
        {
            await _input.CompleteAsync().ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            LogTransportFailed(exception, Info.ConnectionId);
        }

        LogEnded(Info.ConnectionId);
    }

    /// <summary>
    /// Runs work for a session on the read loop, unless the connection has ended by then. Called on any thread. Needs no memory.
    /// </summary>
    public void RunOnReadLoop(ReadLoopWork work)
    {
        lock (_workLock)
        {
            if (_isWorkRefused)
            {
                return;
            }

            if (_lastWork is null)
            {
                _firstWork = work;
            }
            else
            {
                _lastWork.Next = work;
            }

            _lastWork = work;
        }

        Wake();
    }

    /// <summary>
    /// Has the read loop look for sessions that ran out of memory. Called on any thread, also under a lock. Needs no memory.
    /// </summary>
    public void OnSessionOutOfMemory()
    {
        _hasSessionOutOfMemory = true;
        Wake();
    }

    /// <summary>
    /// Ends all sessions and tells the client why the connection closes. Without an AMQP header there is no way to tell it, so
    /// the transport just closes. Called by the read loop.
    /// </summary>
    public void CloseWithError(string condition, string description)
    {
        switch (_phase)
        {
            case Phase.Closing or Phase.Ended:
                return;
            case Phase.Header or Phase.Sasl or Phase.HeaderAfterSasl:
                if (IsProtocolError(condition))
                {
                    LogRefusal(description);
                }
                else
                {
                    LogAborted(Info.ConnectionId, description);
                }

                _phase = Phase.Ended;
                return;
            case Phase.Open:
                // A close frame is valid only after an open frame.
                SendOpen();
                break;
        }

        if (IsProtocolError(condition) && Host.ProtocolWarnings.TryTake(_clock, out var unlogged))
        {
            LogProtocolError(Info.ConnectionId, condition, description, unlogged);
        }
        else
        {
            LogClosedWithError(Info.ConnectionId, condition, description);
        }

        _phase = Phase.Closing;
        StartCloseLimit();
        EndSessionsAndClose(new AmqpErrorInfo(condition, description));
    }

    public void OnSessionEnded(ushort channel, AmqpErrorInfo? error)
    {
        if (error is { } value)
        {
            LogSessionEndedWithError(Info.ConnectionId, channel, value.Condition, value.Description);
        }
        else
        {
            LogSessionEnded(Info.ConnectionId, channel);
        }
    }

    public void OnHandlerFailed(Exception exception) => LogFailed(exception, Info.ConnectionId);

    private async Task ReadAsync()
    {
        while (_phase != Phase.Ended)
        {
            if (Outbox.IsControlFull)
            {
                // The client does not read our answers, so do not read more of its requests.
                await _wake.WaitAsync().ConfigureAwait(false);
                HandleWake();
                continue;
            }

            ReadResult result;
            try
            {
                result = await _reads.WaitAsync(_input.ReadAsync()).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                LogTransportFailed(exception, Info.ConnectionId);
                OnDisconnected();
                return;
            }

            var buffer = result.Buffer;
            if (buffer.Length > _unprocessed)
            {
                Volatile.Write(ref _lastReceived, _clock.GetTimestamp());
            }

            bool isWaitingForMore;
            Outbox.BeginProcessing();
            try
            {
                isWaitingForMore = ProcessBuffer(ref buffer);
                _unprocessed = buffer.Length;
                _input.AdvanceTo(buffer.Start, isWaitingForMore ? buffer.End : buffer.Start);
                HandleWake();
            }
            finally
            {
                Outbox.EndProcessing();
            }

            if (result.IsCompleted && isWaitingForMore && _phase != Phase.Ended)
            {
                OnDisconnected();
            }
        }
    }

    /// <summary>
    /// Processes everything that is complete and removes it from the buffer. Returns false when it stopped before that,
    /// because the client does not read our answers.
    /// </summary>
    private bool ProcessBuffer(ref ReadOnlySequence<byte> buffer)
    {
        while (_phase != Phase.Ended)
        {
            if (Outbox.IsControlFull)
            {
                return false;
            }

            var isProcessed = _phase is Phase.Header or Phase.HeaderAfterSasl
                ? TryProcessProtocolHeader(ref buffer)
                : TryProcessFrame(ref buffer);
            if (!isProcessed)
            {
                return true;
            }
        }

        return true;
    }

    private bool TryProcessProtocolHeader(ref ReadOnlySequence<byte> buffer)
    {
        if (buffer.Length < ProtocolHeaderSize)
        {
            return false;
        }

        Span<byte> header = stackalloc byte[ProtocolHeaderSize];
        buffer.Slice(0, ProtocolHeaderSize).CopyTo(header);
        buffer = buffer.Slice(ProtocolHeaderSize);

        if (header.SequenceEqual(SaslNegotiator.AmqpHeader))
        {
            Outbox.SendBytes(SaslNegotiator.AmqpHeader);
            _phase = Phase.Open;
        }
        else if (_phase == Phase.Header && header.SequenceEqual(SaslNegotiator.SaslHeader))
        {
            SaslNegotiator.Start(Outbox);
            _phase = Phase.Sasl;
        }
        else
        {
            // The answer to an unsupported header is a supported one (part 2, section 2.2).
            Outbox.SendBytes(SaslNegotiator.SaslHeader);
            LogRefusal("The protocol header is not supported.");
            _phase = Phase.Ended;
        }

        return true;
    }

    private bool TryProcessFrame(ref ReadOnlySequence<byte> buffer)
    {
        // The size of SASL frames is fixed (part 5, section 5.3.1).
        var maxFrameSize = _phase == Phase.Sasl ? ConnectionOutbox.MinMaxFrameSize : MaxFrameSize;
        if (!FrameReader.TryRead(buffer, maxFrameSize, out var header, out var problem))
        {
            return false;
        }

        if (problem is not null)
        {
            // The position of the next frame is unknown, so nothing after this one can be read.
            buffer = buffer.Slice(buffer.End);
            if (_phase == Phase.Closing)
            {
                _phase = Phase.Ended;
            }

            CloseWithError(AmqpErrorConditions.FramingError, problem);
            return true;
        }

        var body = buffer.Slice(header.BodyOffset, header.BodyLength);
        buffer = buffer.Slice(header.Size);
        if (body.IsSingleSegment)
        {
            ProcessFrame(header, body.FirstSpan);
            return true;
        }

        byte[]? copy = null;
        OutOfMemoryException? failure = null;
        try
        {
            copy = Host.RentFrame(header.BodyLength);
        }
        catch (OutOfMemoryException exception)
        {
            failure = exception;
        }

        if (copy is null)
        {
            Span<byte> start = stackalloc byte[Math.Min(header.BodyLength, MaxDescriptorSize)];
            body.Slice(0, start.Length).CopyTo(start);
            OnFrameFailed(header, start, failure!);
            return true;
        }

        try
        {
            body.CopyTo(copy);
            ProcessFrame(header, copy.AsSpan(0, header.BodyLength));
        }
        finally
        {
            // A SASL frame can contain a key.
            ArrayPool<byte>.Shared.Return(copy, clearArray: header.Type == FrameType.Sasl);
        }

        return true;
    }

    private void ProcessFrame(in FrameHeader header, ReadOnlySpan<byte> body)
    {
        if (_logger.IsEnabled(LogLevel.Trace))
        {
            LogFrame(Info.ConnectionId, GetFrameName(header, body), header.Size, header.Channel);
        }

        try
        {
            switch (_phase)
            {
                case Phase.Sasl:
                    ProcessSaslFrame(header, body);
                    break;
                case Phase.Closing:
                    if (header.Type == FrameType.Amqp && !body.IsEmpty && AmqpDescriptor.Peek(body).Code == AmqpDescriptor.Close)
                    {
                        _phase = Phase.Ended;
                    }

                    break;
                default:
                    if (header.Type != FrameType.Amqp)
                    {
                        CloseWithError(AmqpErrorConditions.FramingError, "A SASL frame is not allowed here.");
                    }
                    else if (!body.IsEmpty)
                    {
                        ProcessAmqpFrame(header.Channel, body);
                    }

                    break;
            }
        }
        catch (AmqpDecodeException exception)
        {
            CloseWithError(AmqpErrorConditions.DecodeError, exception.Message);
        }
        catch (Exception exception)
        {
            OnFrameFailed(header, body, exception);
        }
    }

    /// <summary>Ends the session of a frame that was not processed, or the whole connection when that is not enough.</summary>
    /// <param name="header">The header of the frame.</param>
    /// <param name="body">The body, or only its start.</param>
    /// <param name="exception">What has happened.</param>
    private void OnFrameFailed(in FrameHeader header, ReadOnlySpan<byte> body, Exception exception)
    {
        OnHandlerFailed(exception);
        if (exception is not OutOfMemoryException || !IsSessionFrame(header, body)
            || !_sessions.TryGetValue(header.Channel, out var session) || session is null || !TryEndSession(session))
        {
            CloseWithError(AmqpErrorConditions.InternalError, "The server failed to process a frame.");
        }
    }

    /// <summary>
    /// Whether a frame can have changed only the session on its channel. A begin frame has none yet, and an end frame none any more.
    /// </summary>
    private bool IsSessionFrame(in FrameHeader header, ReadOnlySpan<byte> body)
    {
        if (_phase != Phase.Opened || header.Type != FrameType.Amqp)
        {
            return false;
        }

        try
        {
            return AmqpDescriptor.Peek(body).Code is >= AmqpDescriptor.Attach and <= AmqpDescriptor.Detach;
        }
        catch (AmqpDecodeException)
        {
            return false;
        }
    }

    /// <summary>
    /// Ends a session for which there was not enough memory. Its window, its deliveries or its links can be wrong, but the other
    /// sessions do not use those. Returns false when it had ended before or cannot be ended, so that the connection has to close.
    /// </summary>
    private bool TryEndSession(AmqpSession session)
    {
        if (session.IsEnded)
        {
            return false;
        }

        try
        {
            session.End(new AmqpErrorInfo(AmqpErrorConditions.InternalError, OutOfMemoryText));

            // Whoever ran out of memory may have made room for the other sessions and not have told them.
            Outbox.WakeRefused();
            return true;
        }
        catch (Exception exception)
        {
            OnHandlerFailed(exception);
            return false;
        }
    }

    /// <summary>
    /// Whether the client caused the error. The other conditions are for a server that stops, a client that is silent, and a failure
    /// that is logged with its exception.
    /// </summary>
    private static bool IsProtocolError(string condition) =>
        condition is not (AmqpErrorConditions.ConnectionForced or AmqpErrorConditions.InternalError);

    /// <summary>Logs a protocol error of a client that has not started AMQP. It is a warning, unless there were too many.</summary>
    private void LogRefusal(string reason)
    {
        if (Host.ProtocolWarnings.TryTake(_clock, out var unlogged))
        {
            LogRefused(Info.ConnectionId, reason, unlogged);
        }
        else
        {
            LogAborted(Info.ConnectionId, reason);
        }
    }

    /// <summary>Returns the name of the performative in a frame, for the log. Does not fail for an invalid frame.</summary>
    private static string GetFrameName(in FrameHeader header, ReadOnlySpan<byte> body)
    {
        if (header.Type != FrameType.Amqp)
        {
            return "SASL";
        }

        if (body.IsEmpty)
        {
            return "empty";
        }

        try
        {
            return AmqpDescriptor.Peek(body).Code switch
            {
                AmqpDescriptor.Open => "open",
                AmqpDescriptor.Begin => "begin",
                AmqpDescriptor.Attach => "attach",
                AmqpDescriptor.Flow => "flow",
                AmqpDescriptor.Transfer => "transfer",
                AmqpDescriptor.Disposition => "disposition",
                AmqpDescriptor.Detach => "detach",
                AmqpDescriptor.End => "end",
                AmqpDescriptor.Close => "close",
                _ => "unknown",
            };
        }
        catch (AmqpDecodeException)
        {
            return "invalid";
        }
    }

    private void ProcessSaslFrame(in FrameHeader header, ReadOnlySpan<byte> body)
    {
        var result = header.Type == FrameType.Sasl ? SaslNegotiator.OnFrame(Outbox, body) : SaslResult.Invalid;
        if (result == SaslResult.Accepted)
        {
            _phase = Phase.HeaderAfterSasl;
            return;
        }

        LogRefusal(result == SaslResult.Refused ? "The SASL mechanism is unknown." : "The SASL exchange is invalid.");
        _phase = Phase.Ended;
    }

    private void ProcessAmqpFrame(ushort channel, ReadOnlySpan<byte> body)
    {
        var descriptor = AmqpDescriptor.Peek(body).Code;
        if (descriptor is < AmqpDescriptor.Open or > AmqpDescriptor.Close)
        {
            throw new AmqpDecodeException("The performative is unknown.");
        }

        if (_phase == Phase.Open)
        {
            ProcessOpen(channel, descriptor, body);
            return;
        }

        switch (descriptor)
        {
            case AmqpDescriptor.Open:
                CloseWithError(AmqpErrorConditions.IllegalState, "The connection is already open.");
                return;
            case AmqpDescriptor.Close:
                ProcessClose(body);
                return;
        }

        if (channel > _channelMax)
        {
            CloseWithError(AmqpErrorConditions.FramingError, "The channel is above the agreed maximum.");
            return;
        }

        if (!_sessions.TryGetValue(channel, out var session))
        {
            if (descriptor == AmqpDescriptor.Begin)
            {
                ProcessBegin(channel, body);
            }
            else if (descriptor != AmqpDescriptor.Detach)
            {
                // A detach frame is ignored, also when the channel never had a session. The .NET SDK can close a link and its
                // session on two threads, and then sends it after the end frame. Closing the connection would take all its
                // other links. Microsoft's AMQP library ignores it too:
                // https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/AmqpConnection.cs#L589-L601
                CloseWithError(AmqpErrorConditions.FramingError, $"The channel has no session. The frame has the descriptor 0x{descriptor:x2}.");
            }

            return;
        }

        if (descriptor == AmqpDescriptor.End)
        {
            AmqpEnd.Decode(body);
            _sessions.Remove(channel);
            session?.End(error: null);
            return;
        }

        if (session is null or { IsEnded: true })
        {
            // The client sent it before it saw our end frame.
            if (descriptor == AmqpDescriptor.Disposition)
            {
                session?.OnDispositionAfterEnd(body);
            }

            return;
        }

        switch (descriptor)
        {
            case AmqpDescriptor.Begin:
                CloseWithError(AmqpErrorConditions.FramingError, "The channel already has a session.");
                break;
            case AmqpDescriptor.Attach:
                session.OnAttach(body);
                break;
            case AmqpDescriptor.Flow:
                session.OnFlow(body);
                break;
            case AmqpDescriptor.Transfer:
                session.OnTransfer(body);
                break;
            case AmqpDescriptor.Disposition:
                session.OnDisposition(body);
                break;
            case AmqpDescriptor.Detach:
                session.OnDetach(body);
                break;
        }
    }

    private void ProcessOpen(ushort channel, ulong descriptor, ReadOnlySpan<byte> body)
    {
        if (descriptor != AmqpDescriptor.Open)
        {
            CloseWithError(AmqpErrorConditions.IllegalState, "The first frame must be an open frame.");
            return;
        }

        if (channel != 0)
        {
            CloseWithError(AmqpErrorConditions.FramingError, "The open frame must use channel 0.");
            return;
        }

        var open = AmqpOpen.Decode(body);
        if (open.MaxFrameSize < ConnectionOutbox.MinMaxFrameSize)
        {
            CloseWithError(AmqpErrorConditions.InvalidField, "The maximum frame size is below 512.");
            return;
        }

        // A peer that does not support a timeout should close the connection with an error (part 2, section 2.4.5).
        if (open.IdleTimeOut is > 0 and < MinClientIdleTimeout)
        {
            CloseWithError(AmqpErrorConditions.NotAllowed, "The idle timeout is below 5000 milliseconds.");
            return;
        }

        if (open.Hostname.HasValue && open.Hostname.Value.Length <= MaxHostNameLength)
        {
            HostName = Encoding.UTF8.GetString(open.Hostname.Value);
        }

        _channelMax = Math.Min(open.ChannelMax, ChannelMax);
        if (open.IdleTimeOut is > 0 and { } idleTimeOut)
        {
            lock (_timerLock)
            {
                _heartbeatInterval = TimeSpan.FromMilliseconds(idleTimeOut / 2.0);
                SetTimer();
            }
        }

        SendOpen();
        Outbox.SetMaxFrameSize(open.MaxFrameSize);
        _phase = Phase.Opened;
        LogOpened(Info.ConnectionId, open.MaxFrameSize, _channelMax, open.IdleTimeOut);
    }

    private void SendOpen() => Outbox.Send(FrameType.Amqp, new AmqpOpen
    {
        ContainerId = Host.ContainerId,
        MaxFrameSize = MaxFrameSize,
        ChannelMax = ChannelMax,
        IdleTimeOut = (uint)IdleTimeout.TotalMilliseconds,
        Properties = Host.OpenProperties,
    });

    private void ProcessClose(ReadOnlySpan<byte> body)
    {
        AmqpClose.Decode(body);
        LogClosedByClient(Info.ConnectionId);
        _phase = Phase.Ended;
        EndSessionsAndClose(error: null);
    }

    private void ProcessBegin(ushort channel, ReadOnlySpan<byte> body)
    {
        var begin = AmqpBegin.Decode(body);

        // First, because a session that is not in the table would never be told that the connection has ended.
        _sessions.Add(channel, null);
        AmqpSession session;
        try
        {
            session = new AmqpSession(this, channel, begin);
        }
        catch (OutOfMemoryException exception)
        {
            var error = new AmqpErrorInfo(AmqpErrorConditions.InternalError, OutOfMemoryText);
            OnHandlerFailed(exception);
            Outbox.RefuseSession(channel, CreateBegin(channel, AmqpSession.GetHandleMax(begin)), error);
            OnSessionEnded(channel, error);
            return;
        }

        _sessions[channel] = session;
        session.TrySend(CreateBegin(channel, session.HandleMax));
        LogSessionBegun(Info.ConnectionId, channel);
    }

    private static AmqpBegin CreateBegin(ushort channel, uint handleMax) => new()
    {
        RemoteChannel = channel,
        NextOutgoingId = SessionWindow.InitialOutgoingId,
        IncomingWindow = SessionWindow.Size,
        OutgoingWindow = SessionWindow.Size,
        HandleMax = handleMax,
    };

    // The links are released first. A client that has seen the close frame can then use at once what they held, on another
    // connection.
    private void EndSessionsAndClose(AmqpErrorInfo? error)
    {
        Outbox.Stop();
        EndSessions();
        Outbox.SendClose(error);
    }

    private void EndSessions()
    {
        foreach (var (_, session) in _sessions)
        {
            // Each session must be told, whatever happens to the others.
            try
            {
                session?.End(error: null);
            }
            catch (Exception exception)
            {
                OnHandlerFailed(exception);
            }
        }

        _sessions.Clear();
    }

    private void OnDisconnected()
    {
        LogDisconnected(Info.ConnectionId);
        _phase = Phase.Ended;
        Outbox.Abort();
    }

    /// <summary>Wakes the read loop, wherever it waits. Called on any thread. Does not throw when there is no memory.</summary>
    private void Wake()
    {
        if (!_wake.Set())
        {
            // Not the timer itself, because the caller can hold a lock. It rings soon enough.
            _isWakeLost = true;
        }

        try
        {
            _input.CancelPendingRead();
        }
        catch (OutOfMemoryException)
        {
            // The transport could not queue the read loop, and has forgotten it. The caller cannot do anything about it, and can hold
            // a lock. What the read loop has to do is noted.
            if (!_reads.Retry())
            {
                _isWakeLost = true;
            }
        }
    }

    private void RequestShutdown()
    {
        _isShutdownRequested = true;
        Wake();
    }

    /// <summary>Does what other threads asked for.</summary>
    private void HandleWake()
    {
        if (_phase == Phase.Ended)
        {
            return;
        }

        if (_isCloseLimitReached)
        {
            _phase = Phase.Ended;
        }
        else if (Outbox.IsWriterEnded)
        {
            OnDisconnected();
        }
        else if (_isShutdownRequested)
        {
            CloseWithError(AmqpErrorConditions.ConnectionForced, "The server is shutting down.");
        }
        else if (_isClientSilent)
        {
            CloseWithError(AmqpErrorConditions.ConnectionForced, "The client was silent for too long.");
        }
        else
        {
            if (_hasSessionOutOfMemory && !EndSessionsOutOfMemory())
            {
                return;
            }

            try
            {
                Outbox.NotifyWritable();
            }
            catch (Exception exception)
            {
                // Links of any session can have missed that they can send again.
                OnWorkFailed(session: null, exception);
                return;
            }

            while (TryDequeueWork(out var work))
            {
                try
                {
                    work.Run();
                }
                catch (Exception exception)
                {
                    if (!OnWorkFailed(work.Session, exception))
                    {
                        return;
                    }
                }
            }
        }
    }

    /// <summary>Ends the sessions with a link that ran out of memory on any thread. Returns whether the connection stays.</summary>
    private bool EndSessionsOutOfMemory()
    {
        // Cleared first, so that a later failure is not lost.
        _hasSessionOutOfMemory = false;
        foreach (var (_, session) in _sessions)
        {
            if (session?.TakeMemoryFailure() is { } exception && !session.IsEnded && !OnWorkFailed(session, exception))
            {
                return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Ends the session of work that has failed, or the whole connection when that is not enough. Returns whether the connection
    /// stays.
    /// </summary>
    private bool OnWorkFailed(AmqpSession? session, Exception exception)
    {
        OnHandlerFailed(exception);
        if (exception is OutOfMemoryException && session is not null && TryEndSession(session))
        {
            return true;
        }

        CloseWithError(AmqpErrorConditions.InternalError, "The server failed to process a link.");
        return false;
    }

    private bool TryDequeueWork([NotNullWhen(true)] out ReadLoopWork? work)
    {
        lock (_workLock)
        {
            work = _firstWork;
            if (work is null)
            {
                return false;
            }

            _firstWork = work.Next;
            if (_firstWork is null)
            {
                _lastWork = null;
            }

            return true;
        }
    }

    /// <summary>
    /// Runs the work that is left until no attach waits for the resolver. All of them have been cancelled by now, so this
    /// takes long only when a resolver ignores that.
    /// </summary>
    private async Task FinishWorkAsync()
    {
        while (true)
        {
            while (TryDequeueWork(out var work))
            {
                try
                {
                    work.Run();
                }
                catch (Exception exception)
                {
                    OnHandlerFailed(exception);
                }
            }

            if (PendingAttaches == 0)
            {
                break;
            }

            StartFinishing();
            await _wake.WaitAsync().ConfigureAwait(false);
        }

        RefuseWork();
    }

    /// <summary>
    /// Has the timer look for a lost wake again and again, because nothing else happens on the connection any more. Does nothing
    /// when it was called before.
    /// </summary>
    private void StartFinishing()
    {
        lock (_timerLock)
        {
            if (!_isFinishing)
            {
                _isFinishing = true;
                _timer!.Change(TimerRetryDelay, Timeout.InfiniteTimeSpan);
            }
        }
    }

    /// <summary>Drops the work that is left, and all that comes later. Whoever still holds a session must not fill the memory.</summary>
    private void RefuseWork()
    {
        lock (_workLock)
        {
            _isWorkRefused = true;
            _firstWork = _lastWork = null;
        }
    }

    private void StartCloseLimit()
    {
        lock (_timerLock)
        {
            _closingSince ??= _clock.GetTimestamp();
            SetTimer();
        }
    }

    private void OnTimer()
    {
        try
        {
            CheckTime();
        }
        catch (OutOfMemoryException exception)
        {
            // It would end the process. What is due stays due, for example the end of a connection whose client does not answer.
            OnHandlerFailed(exception);
            RetryTimer();
        }
    }

    private void RetryTimer()
    {
        lock (_timerLock)
        {
            if (!_isTimerStopped)
            {
                _timer!.Change(TimerRetryDelay, Timeout.InfiniteTimeSpan);
            }
        }
    }

    private void CheckTime()
    {
        var sendHeartbeat = false;
        var isLimitReached = false;
        lock (_timerLock)
        {
            if (_isTimerStopped)
            {
                return;
            }

            if (_isFinishing)
            {
                _timer!.Change(TimerRetryDelay, Timeout.InfiniteTimeSpan);
            }
            else
            {
                if (_closingSince is { } since)
                {
                    isLimitReached = _isCloseLimitReached = _clock.GetElapsedTime(since) >= CloseLimit;
                }
                else
                {
                    isLimitReached = _isClientSilent = _clock.GetElapsedTime(Volatile.Read(ref _lastReceived)) >= ReceiveLimit;
                    sendHeartbeat = _heartbeatInterval > TimeSpan.Zero && _clock.GetElapsedTime(Outbox.LastSent) >= _heartbeatInterval;
                }

                if (!isLimitReached)
                {
                    SetTimer(sendHeartbeat);
                }
            }
        }

        if (sendHeartbeat)
        {
            Outbox.SendHeartbeat();
        }

        if (isLimitReached && _isCloseLimitReached)
        {
            Outbox.Abort();
        }

        Host.SharedMemory.RetryLostWake();
        if (!Outbox.RetryLostWake())
        {
            // Also after the close limit, because the connection waits for the writer, and nothing else would wake that.
            RetryTimer();
        }

        if (isLimitReached || _isWakeLost)
        {
            // Not earlier, because what is above can run out of memory too. The next call then still knows it.
            _isWakeLost = false;
            Wake();
        }

        // The read always, because nobody tells us when the transport loses the read loop. That also happens when data arrives.
        if (!_reads.Retry() || _isWakeLost)
        {
            RetryTimer();
        }
    }

    /// <summary>
    /// Sets the only timer of the connection to the next moment at which there may be something to do. Traffic does not
    /// touch the timer: when it fires too early, it is set again.
    /// </summary>
    private void SetTimer(bool isHeartbeatSent = false)
    {
        TimeSpan due;
        if (_closingSince is { } since)
        {
            due = CloseLimit - _clock.GetElapsedTime(since);
        }
        else
        {
            due = ReceiveLimit - _clock.GetElapsedTime(Volatile.Read(ref _lastReceived));
            if (_heartbeatInterval > TimeSpan.Zero)
            {
                var untilHeartbeat = isHeartbeatSent ? _heartbeatInterval : _heartbeatInterval - _clock.GetElapsedTime(Outbox.LastSent);
                due = untilHeartbeat < due ? untilHeartbeat : due;
            }
        }

        // Timers work in whole milliseconds. Rounding down would make them fire just too early, again and again.
        _timer!.Change(TimeSpan.FromMilliseconds(Math.Max(Math.Ceiling(due.TotalMilliseconds), 0)), Timeout.InfiniteTimeSpan);
    }

    [LoggerMessage(EventId = 1, Level = LogLevel.Debug, Message = "Connection {ConnectionId} started from {RemoteEndPoint}.")]
    private partial void LogStarted(string connectionId, string? remoteEndPoint);

    [LoggerMessage(EventId = 2, Level = LogLevel.Debug, Message = "Connection {ConnectionId} opened. Client: max-frame-size {MaxFrameSize}, idle-time-out {IdleTimeOut}. Agreed channel-max {ChannelMax}.")]
    private partial void LogOpened(string connectionId, uint maxFrameSize, ushort channelMax, uint? idleTimeOut);

    [LoggerMessage(EventId = 3, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: session {Channel} began.")]
    private partial void LogSessionBegun(string connectionId, ushort channel);

    [LoggerMessage(EventId = 4, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: session {Channel} ended.")]
    private partial void LogSessionEnded(string connectionId, ushort channel);

    [LoggerMessage(EventId = 5, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: session {Channel} ended with {Condition}: {Description}")]
    private partial void LogSessionEndedWithError(string connectionId, ushort channel, string condition, string? description);

    [LoggerMessage(EventId = 6, Level = LogLevel.Debug, Message = "Connection {ConnectionId} closed by the client.")]
    private partial void LogClosedByClient(string connectionId);

    [LoggerMessage(EventId = 7, Level = LogLevel.Debug, Message = "Connection {ConnectionId} closed with {Condition}: {Description}")]
    private partial void LogClosedWithError(string connectionId, string condition, string description);

    [LoggerMessage(EventId = 8, Level = LogLevel.Debug, Message = "Connection {ConnectionId} closed before AMQP started: {Reason}")]
    private partial void LogAborted(string connectionId, string reason);

    [LoggerMessage(EventId = 9, Level = LogLevel.Debug, Message = "Connection {ConnectionId} was disconnected.")]
    private partial void LogDisconnected(string connectionId);

    [LoggerMessage(EventId = 10, Level = LogLevel.Debug, Message = "Connection {ConnectionId} ended.")]
    private partial void LogEnded(string connectionId);

    [LoggerMessage(EventId = 11, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: the transport failed.")]
    private partial void LogTransportFailed(Exception exception, string connectionId);

    [LoggerMessage(EventId = 12, Level = LogLevel.Error, Message = "Connection {ConnectionId}: the server failed.")]
    private partial void LogFailed(Exception exception, string connectionId);

    [LoggerMessage(EventId = 13, Level = LogLevel.Trace, Message = "Connection {ConnectionId}: received a frame on channel {Channel} with {Size} bytes: {Performative}.", SkipEnabledCheck = true)]
    private partial void LogFrame(string connectionId, string performative, int size, ushort channel);

    [LoggerMessage(EventId = 19, Level = LogLevel.Warning, Message = "Connection {ConnectionId} closed because of a protocol error, with {Condition}: {Description} Such warnings left out since the last one, at most 10 a minute: {UnloggedWarnings}.")]
    private partial void LogProtocolError(string connectionId, string condition, string description, long unloggedWarnings);

    [LoggerMessage(EventId = 20, Level = LogLevel.Warning, Message = "Connection {ConnectionId} closed because of a protocol error before AMQP started: {Reason} Such warnings left out since the last one, at most 10 a minute: {UnloggedWarnings}.")]
    private partial void LogRefused(string connectionId, string reason, long unloggedWarnings);
}

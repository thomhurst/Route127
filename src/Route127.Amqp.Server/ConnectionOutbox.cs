using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.InteropServices;
using Route127.Memory;
using Microsoft.Extensions.Logging;
using Route127.Amqp.Server.Links;

namespace Route127.Amqp.Server;

/// <summary>
/// The frames that one connection still has to write, and the task that writes them. The task is the only code that touches
/// the <see cref="PipeWriter"/>.
/// </summary>
/// <remarks>
/// <para>
/// Control frames are encoded at once, into one buffer, and are written before all transfers. Transfers wait in one queue
/// for each link. The links take turns, one frame at a time. A frame that must not pass the transfers of its own link goes
/// through <see cref="SendAfterTransfers"/>.
/// </para>
/// <para>
/// All members are thread-safe and never block, except that only one caller may run <see cref="RunWriterAsync"/>. The lock
/// is the last one in the lock order: nothing is called while it is held, except
/// <see cref="TransferQueue.OnDeliveryStarted"/>. The links guard their own state with it too.
/// </para>
/// </remarks>
internal sealed class ConnectionOutbox
{
    /// <summary>From this number of queued bytes on, deliveries are refused.</summary>
    public const int HighWaterBytes = 256 * 1024;

    /// <summary>From this number of queued deliveries on, more are refused.</summary>
    public const int HighWaterDeliveries = 1000;

    /// <summary>
    /// What a counted delivery costs besides the content of its two arrays: its item, in an array that can be half empty,
    /// and the headers of the arrays. Rounded up.
    /// </summary>
    public const int CountedDeliveryCost = 200;

    /// <summary>The bytes of deliveries that are counted together.</summary>
    public const int CountedBlockSize = 8 * 1024;

    /// <summary>From this number of bytes of control frames on, the connection must stop reading.</summary>
    public const int ControlLimit = 256 * 1024;

    /// <summary>The longest delivery tag (part 2, section 2.8.7).</summary>
    public const int MaxTagLength = 32;

    /// <summary>The smallest maximum frame size, which also applies until the client has sent its own (part 2, section 2.7.1).</summary>
    public const int MinMaxFrameSize = 512;

    // The writer flushes when it has written about this much.
    private const int FlushThreshold = 64 * 1024;

    // Larger frames would delay the other links and the control frames.
    private const int MaxTransferFrameSize = 64 * 1024;

    // Room for the frame header and the performative of a transfer with the longest tag.
    private const int MaxTransferOverhead = 80;

    // The transfer frames that are taken in one go, to take the lock less often.
    private const int MaxPicks = 16;

    // The flushes that the writer may do on the thread of the read loop before it moves to another one. The second is for what
    // other threads queued during the first.
    private const int MaxFlushesOnReadLoop = 2;

    private readonly Lock _lock = new();
    private readonly Func<IThreadPoolWorkItem, bool>? _writerQueue;
    private readonly AsyncSignal _writerSignal;
    private readonly TimeProvider _clock;
    private readonly Action _wakeReadLoop;

    // Nothing else counts a settled delivery, because the broker has let go of its message, or a response, which nobody keeps.
    // The message of any other unsettled delivery is still in the broker, and UnsettledTotal counts the rest.
    private readonly BlockCharge _counted;
    private readonly ILogger _logger;
    private readonly string _connectionId;
    private readonly FrameBuffer _control = new();
    private readonly DispositionBatcher _dispositions = new();
    private readonly QueuedItems _items = new();
    private readonly Queue<TransferQueue> _ready = new();
    private readonly List<TransferQueue> _refused = [];
    // Belongs to the writer. Created for the first transfer, so an idle connection does not have it.
    private Pick[]? _picks;

    // The queues with unreported deliveries. Belongs to the writer. Created when an observer counts deliveries.
    private List<TransferQueue>? _unreported;

    private PipeWriter? _output;
    private volatile PipeWait<FlushResult>? _flushes;
    private int _maxFrameSize = MinMaxFrameSize;
    private int _queuedBytes;
    private int _queuedDeliveries;

    // Whether a delivery that is not in one block waits. It is not in _queuedBytes, because small messages on other links would
    // otherwise be refused for as long as the client takes to read it.
    private bool _hasLarge;
    private long _lastSent;
    private bool _isAboveMark;
    private bool _hasFreedUnsettled;
    private bool _hasFreedLarge;
    private bool _isHeartbeatDue;
    private bool _isSealed;
    private bool _isCompleted;
    private volatile bool _isControlFull;
    private volatile bool _isAborted;
    private volatile bool _isWriterEnded;

    // Whether there was no memory to wake the writer. The timer of the connection then does it.
    private volatile bool _isWakeLost;

    // The managed ids of the threads that run the read loop, and the writer for the read loop. 0 is no thread.
    private volatile int _readLoopThread;
    private volatile int _borrowedThread;

    // Belongs to the read loop.
    private bool _isWakeDeferred;

    /// <summary>Creates the outbox of one connection.</summary>
    /// <param name="clock">The connection clock.</param>
    /// <param name="budget">Counts the deliveries that wait and that nobody else counts.</param>
    /// <param name="wakeReadLoop">
    /// Called without a lock, on any thread, when <see cref="IsControlFull"/>, <see cref="IsWriterEnded"/> or the result of
    /// <see cref="NotifyWritable"/> may have changed.
    /// </param>
    /// <param name="logger">Gets each delivery that is written.</param>
    /// <param name="connectionId">The id of the connection, for the log.</param>
    /// <param name="writerQueue">Runs the writer on another thread, or returns false. Null for the thread pool. Tests pass their own.</param>
    public ConnectionOutbox(
        TimeProvider clock, IMemoryBudget budget, Action wakeReadLoop, ILogger logger, string connectionId, Func<IThreadPoolWorkItem, bool>? writerQueue = null)
    {
        _writerQueue = writerQueue;
        _writerSignal = new AsyncSignal(writerQueue);
        _logger = logger;
        _connectionId = connectionId;
        _clock = clock;
        _wakeReadLoop = wakeReadLoop;
        _counted = new BlockCharge(budget, CountedBlockSize);
        _lastSent = clock.GetTimestamp();
    }

    /// <summary>
    /// The lock of the outbox. A link takes it to check its own state and send in one step, which works because the same
    /// thread can take it again. Do not call <see cref="Discard"/> or <see cref="StopSession"/> with it: they wake the read loop.
    /// </summary>
    public Lock Lock => _lock;

    /// <summary>
    /// Whether <see cref="SharedConnectionMemory"/> has this outbox in its list, or is about to wake it. Only for code that holds
    /// the lock.
    /// </summary>
    public bool IsWaitingForOthers { get; set; }

    /// <summary>The place in the list of <see cref="SharedConnectionMemory"/>, which alone uses these three members.</summary>
    internal bool IsInWaitingList { get; set; }

    internal ConnectionOutbox? PreviousWaiting { get; set; }

    internal ConnectionOutbox? NextWaiting { get; set; }

    /// <summary>The time at which something was last written, as a timestamp of the connection clock.</summary>
    public long LastSent => Volatile.Read(ref _lastSent);

    /// <summary>
    /// Whether the client reads our answers so slowly that the connection must not read more requests. Without this, a
    /// client that only writes could fill the memory.
    /// </summary>
    public bool IsControlFull => _isControlFull;

    /// <summary>Whether the writer has stopped. Unless the connection asked for it, the client is gone.</summary>
    public bool IsWriterEnded => _isWriterEnded;

    /// <summary>Whether the outbox refuses deliveries because too much is queued.</summary>
    public bool IsAboveHighWaterMark
    {
        get
        {
            lock (_lock)
            {
                return _isAboveMark;
            }
        }
    }

    /// <summary>The number of queued items for which there is memory. For tests.</summary>
    internal int ItemCapacity
    {
        get
        {
            lock (_lock)
            {
                return _items.Capacity;
            }
        }
    }

    /// <summary>Sets the largest frame that the client accepts.</summary>
    public void SetMaxFrameSize(uint maxFrameSize)
    {
        lock (_lock)
        {
            _maxFrameSize = (int)Math.Clamp(maxFrameSize, MinMaxFrameSize, int.MaxValue);
        }
    }

    /// <summary>
    /// The read loop starts to process what it has received. Until <see cref="EndProcessing"/>, what this thread queues does
    /// not wake the writer.
    /// </summary>
    public void BeginProcessing() => _readLoopThread = Environment.CurrentManagedThreadId;

    /// <summary>
    /// Writes what was queued since <see cref="BeginProcessing"/>, on this thread when the writer waits for work. That saves
    /// waking another thread, and moving the frames to its CPU. Called by the read loop, without a lock.
    /// </summary>
    public void EndProcessing()
    {
        _readLoopThread = 0;
        if (!_isWakeDeferred)
        {
            return;
        }

        _isWakeDeferred = false;
        _borrowedThread = Environment.CurrentManagedThreadId;
        _writerSignal.SetAndRun();
        _borrowedThread = 0;
    }

    /// <summary>Queues bytes that are not a frame.</summary>
    public void SendBytes(ReadOnlySpan<byte> bytes)
    {
        lock (_lock)
        {
            if (_isSealed)
            {
                return;
            }

            _control.AppendBytes(bytes);
        }

        WakeWriter();
    }

    /// <summary>Queues a frame that belongs to the connection.</summary>
    public void Send<T>(FrameType type, scoped in T performative)
        where T : IAmqpPerformative, allows ref struct
    {
        lock (_lock)
        {
            if (_isSealed)
            {
                return;
            }

            if (!_control.TryAppend(type, channel: 0, performative, _maxFrameSize))
            {
                throw new InvalidOperationException("The frame is larger than the maximum frame size.");
            }
        }

        WakeWriter();
    }

    /// <summary>
    /// Queues a control frame for a session. Does nothing when the session has ended. Returns false, without any effect,
    /// when the frame is larger than the client accepts.
    /// </summary>
    public bool TrySend<T>(SessionWindow session, scoped in T performative)
        where T : IAmqpPerformative, allows ref struct
    {
        lock (_lock)
        {
            if (_isSealed || session.IsEnded)
            {
                return true;
            }

            if (!_control.TryAppend(FrameType.Amqp, session.Channel, performative, _maxFrameSize))
            {
                return false;
            }

            UpdateControlFull();
        }

        WakeWriter();
        return true;
    }

    /// <summary>Queues a flow frame with the current state of the session, and of a link when there is one.</summary>
    public void SendFlow(SessionWindow session, LinkFlow? link)
    {
        lock (_lock)
        {
            if (_isSealed || session.IsEnded)
            {
                return;
            }

            AppendFlow(session, link);
            UpdateControlFull();
        }

        WakeWriter();
    }

    /// <summary>
    /// Queues a disposition that settles a delivery. Texts and maps are left out when the client's maximum frame size is too
    /// small for them.
    /// </summary>
    /// <param name="session">The session of the delivery.</param>
    /// <param name="isReceiver">True for a delivery from the client, false for one to the client.</param>
    /// <param name="deliveryId">The id of the delivery.</param>
    /// <param name="outcome">The outcome. It is copied.</param>
    public void SendDisposition(SessionWindow session, bool isReceiver, uint deliveryId, in DeliveryOutcome outcome)
    {
        lock (_lock)
        {
            if (_isSealed || session.IsEnded)
            {
                return;
            }

            _dispositions.Append(_control, session, isReceiver, deliveryId, outcome, _maxFrameSize);
            UpdateControlFull();
        }

        WakeWriter();
    }

    /// <summary>
    /// Queues a delivery. Returns false, without any effect, when the session window is closed, the outbox is full, the client
    /// has too many unsettled deliveries, a large delivery waits already and this is another one, or the link has ended. Except in
    /// the last case, <see cref="TransferQueue.OnWritable"/> follows.
    /// </summary>
    /// <remarks>Copies the tag and the prefix. The caller checks the link credit.</remarks>
    public bool TryEnqueue(TransferQueue queue, in LinkTransfer transfer)
    {
        if (transfer.DeliveryTag.Length > MaxTagLength)
        {
            throw new ArgumentException("A delivery tag has at most 32 bytes.", nameof(transfer));
        }

        lock (_lock)
        {
            if (_isSealed || queue.IsClosed || queue.Session.IsEnded)
            {
                return false;
            }

            var isLarge = transfer.Rest is not null;
            if (!CanAccept(queue.Session, isUnsettled: !transfer.Settled, isLarge))
            {
                if (!queue.IsRefused)
                {
                    AllocationFaults.BeforeAllocation();
                    _refused.Add(queue);
                    queue.IsRefused = true;
                    queue.IsRefusedUnsettled = true;
                    queue.IsRefusedLarge = true;
                }

                queue.IsRefusedUnsettled &= !transfer.Settled;
                queue.IsRefusedLarge &= isLarge;
                return false;
            }

            // Everything that allocates comes before the first change that matters. A queue without items may have a turn.
            var item = CreateItem(transfer);
            Schedule(queue);
            AllocationFaults.BeforeAllocation();
            _items.Enqueue(queue, item);
            queue.LastFlow = null;
            queue.Session.QueuedDeliveries++;
            if (!transfer.Settled)
            {
                queue.Session.QueuedUnsettled++;
            }

            if (item.IsCounted)
            {
                _counted.Change(GetCost(item));
            }

            _queuedDeliveries++;
            if (isLarge)
            {
                _hasLarge = true;
            }
            else
            {
                _queuedBytes += item.Length;
            }

            _isAboveMark = _queuedBytes >= HighWaterBytes || _queuedDeliveries >= HighWaterDeliveries;
        }

        WakeWriter();
        return true;
    }

    /// <summary>Queues a frame about a link behind the deliveries that the link already has. A detach closes the queue.</summary>
    /// <remarks>
    /// A flow replaces one that still waits behind the same deliveries. Otherwise a client that keeps its window closed and
    /// repeats its drain request could fill the memory. One answer to several requests is allowed (part 2, section 2.7.4).
    /// </remarks>
    public void SendAfterTransfers(TransferQueue queue, TrailingFrame frame)
    {
        lock (_lock)
        {
            if (_isSealed || queue.IsClosed || queue.Session.IsEnded)
            {
                return;
            }

            queue.IsClosed = frame is TrailingFrame.Detach;
            if (queue.ItemCount == 0)
            {
                AppendTrailing(queue, frame);
                UpdateControlFull();
            }
            else if (frame is TrailingFrame.Flow newer && queue.LastFlow is { } waiting)
            {
                waiting.Link = newer.Link;
            }
            else
            {
                _items.Enqueue(queue, new TransferQueue.Item { Trailing = frame });
                queue.LastFlow = frame as TrailingFrame.Flow;
            }
        }

        WakeWriter();
    }

    /// <summary>Closes the queue of a link and sends its detach, before anything that waits. Does nothing when it was sent already.</summary>
    public void SendDetach(TransferQueue queue, AmqpErrorInfo? error)
    {
        lock (_lock)
        {
            queue.IsClosed = true;
            if (_isSealed || queue.Session.IsEnded || queue.IsDetachSent)
            {
                return;
            }

            AppendTrailing(queue, new TrailingFrame.Detach(error));
            UpdateControlFull();
        }

        WakeWriter();
    }

    /// <summary>Drops what a link still has to send and closes its queue, because the client has ended the link.</summary>
    public void Discard(TransferQueue queue)
    {
        bool wake;
        lock (_lock)
        {
            queue.IsClosed = true;
            _refused.Remove(queue);
            var wasFull = queue.Session.IsUnsettledFull;
            var hadLarge = _hasLarge;
            DropItems(queue);

            // Last, because it can allocate. The items of a queue that is in no list would never be dropped.
            queue.Session.Unpark(queue);
            wake = LeaveHighWaterMark() | ((wasFull || hadLarge) && _refused.Count > 0);
        }

        if (wake)
        {
            _wakeReadLoop();
        }
    }

    /// <summary>Applies the window that the client announced, and continues with the transfers that waited for it.</summary>
    public void UpdateWindow(SessionWindow session, uint? clientNextIncomingId, uint clientIncomingWindow)
    {
        lock (_lock)
        {
            session.UpdateRemoteWindow(clientNextIncomingId, clientIncomingWindow);
            if (session.RemoteWindow == 0 || session.Parked.Count == 0)
            {
                return;
            }

            foreach (var queue in session.Parked)
            {
                _ready.Enqueue(queue);
            }

            session.Parked.Clear();
        }

        WakeWriter();
    }

    /// <summary>
    /// Drops the transfers of a session. Nothing is sent for it after that, except for the end frame of <see cref="SendEnd"/>.
    /// </summary>
    public void StopSession(SessionWindow session)
    {
        bool wake;
        lock (_lock)
        {
            if (session.IsEnded)
            {
                return;
            }

            session.IsEnded = true;
            var wasFull = session.IsUnsettledFull;
            var hadLarge = _hasLarge;
            DropSession(session);

            // What is left was queued when the whole connection stopped.
            session.QueuedUnsettled = 0;
            wake = LeaveHighWaterMark() | ((wasFull || hadLarge) && _refused.Count > 0);
        }

        if (wake)
        {
            _wakeReadLoop();
        }
    }

    /// <summary>
    /// Refuses a session. A begin frame has no field for an error (part 2, section 2.7.2), so the end frame follows at once.
    /// </summary>
    public void RefuseSession(ushort channel, in AmqpBegin begin, AmqpErrorInfo error)
    {
        lock (_lock)
        {
            if (_isSealed)
            {
                return;
            }

            _control.TryAppend(FrameType.Amqp, channel, begin, _maxFrameSize);
            AppendError(channel, new ErrorFrame(AmqpDescriptor.End, error));
            UpdateControlFull();
        }

        WakeWriter();
    }

    /// <summary>
    /// Queues the end frame of a session. Call it once, after <see cref="StopSession"/> and after the links have been released.
    /// Does nothing when the connection closes.
    /// </summary>
    public void SendEnd(SessionWindow session, AmqpErrorInfo? error)
    {
        lock (_lock)
        {
            if (_isSealed)
            {
                return;
            }

            AppendError(session.Channel, new ErrorFrame(AmqpDescriptor.End, error));
            UpdateControlFull();
        }

        WakeWriter();
    }

    /// <summary>
    /// Drops all transfers. Nothing is queued for the connection after that, except for the close frame of <see cref="SendClose"/>.
    /// </summary>
    public void Stop()
    {
        lock (_lock)
        {
            DropAll();
            _isSealed = true;
        }
    }

    /// <summary>
    /// Queues the close frame, which is the last frame of the connection. Call it once, after <see cref="Stop"/> and after the
    /// links have been released.
    /// </summary>
    public void SendClose(AmqpErrorInfo? error)
    {
        lock (_lock)
        {
            if (_isCompleted)
            {
                return;
            }

            AppendError(channel: 0, new ErrorFrame(AmqpDescriptor.Close, error));
        }

        WakeWriter();
    }

    /// <summary>Asks for an empty frame, unless something else is written first.</summary>
    public void SendHeartbeat()
    {
        lock (_lock)
        {
            _isHeartbeatDue = !_isSealed;
        }

        WakeWriter();
    }

    /// <summary>
    /// Calls <see cref="TransferQueue.OnWritable"/> for every link that had a delivery refused and can now have one accepted.
    /// Called by the read loop.
    /// </summary>
    public void NotifyWritable()
    {
        List<TransferQueue>? writable = null;
        lock (_lock)
        {
            for (var i = _refused.Count - 1; i >= 0; i--)
            {
                var queue = _refused[i];
                if (CanAccept(queue.Session, queue.IsRefusedUnsettled, queue.IsRefusedLarge))
                {
                    queue.IsRefused = false;
                    _refused.RemoveAt(i);
                    (writable ??= []).Add(queue);
                }
            }
        }

        // The one that was refused first gets the first chance.
        for (var i = (writable?.Count ?? 0) - 1; i >= 0; i--)
        {
            writable![i].OnWritable();
        }
    }

    /// <summary>
    /// Makes the read loop call <see cref="NotifyWritable"/> if a link waits for that. Called without the lock, after unsettled
    /// deliveries were removed from a full session.
    /// </summary>
    public void WakeRefused()
    {
        bool wake;
        lock (_lock)
        {
            wake = _refused.Count > 0;
        }

        if (wake)
        {
            _wakeReadLoop();
        }
    }

    /// <summary>
    /// Does the same when <see cref="SharedConnectionMemory"/> has taken this outbox from its list. A link that has to wait again
    /// puts it back.
    /// </summary>
    public void OnOthersMadeRoom()
    {
        bool wake;
        lock (_lock)
        {
            IsWaitingForOthers = false;
            wake = _refused.Count > 0;
        }

        if (wake)
        {
            _wakeReadLoop();
        }
    }

    /// <summary>Makes the writer stop after it has written the control frames that are queued.</summary>
    public void Complete()
    {
        lock (_lock)
        {
            DropAll();
            _isSealed = true;
            _isCompleted = true;
        }

        WakeWriter();
    }

    /// <summary>
    /// Makes the writer stop at once, also when it waits for the client to read. Does nothing when the output is completed.
    /// </summary>
    public void Abort()
    {
        _isAborted = true;
        try
        {
            Volatile.Read(ref _output)?.CancelPendingFlush();
        }
        catch (ObjectDisposedException)
        {
            // The writer has completed the output, or does so now. The PipeWriter of a stream, which TLS uses, then disposes the
            // CancellationTokenSource that this call cancels. That source allows both at the same time. A lock cannot prevent
            // this, because completing the output can wait for the client, and only this call ends that wait.
        }
        catch (OutOfMemoryException)
        {
            // The flush has ended, but the transport could not queue the writer. RetryLostWake does that.
            _isWakeLost = true;
        }

        WakeWriter();
    }

    /// <summary>
    /// Wakes the writer when there was no memory for that before, also when the transport had none after a flush. The timer of the
    /// connection calls it, because nothing else may be queued. Returns false when there is still no memory.
    /// </summary>
    public bool RetryLostWake()
    {
        if (_isWakeLost)
        {
            // First, so that a wake that gets lost meanwhile is not forgotten.
            _isWakeLost = false;
            WakeWriter();
        }

        // Always, because nobody tells us when the transport loses the writer.
        return _flushes?.Retry() != false && !_isWakeLost;
    }

    /// <summary>Writes until <see cref="Complete"/>, <see cref="Abort"/> or the client is gone. Then completes the output.</summary>
    /// <returns>The error of the transport, or null.</returns>
    public async Task<Exception?> RunWriterAsync(PipeWriter output)
    {
        Exception? failure = null;
        Volatile.Write(ref _output, output);
        var flushesOnReadLoop = 0;
        try
        {
            var flushes = PipeWait.ForFlushes(output, _writerQueue);
            _flushes = flushes;
            while (!_isAborted)
            {
                if (WriteQueued(output))
                {
                    Volatile.Write(ref _lastSent, _clock.GetTimestamp());
                    ReportDeliveries();
                    var flush = await flushes.WaitAsync(output.FlushAsync()).ConfigureAwait(false);
                    if (flush.IsCompleted)
                    {
                        break;
                    }

                    // Other threads can queue frames without end, and the read loop has to go on.
                    if (_borrowedThread != Environment.CurrentManagedThreadId)
                    {
                        flushesOnReadLoop = 0;
                    }
                    else if (++flushesOnReadLoop == MaxFlushesOnReadLoop)
                    {
                        flushesOnReadLoop = 0;
                        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);
                    }
                }
                else if (IsFinished())
                {
                    break;
                }
                else
                {
                    flushesOnReadLoop = 0;
                    await _writerSignal.WaitAsync().ConfigureAwait(false);
                }
            }
        }
        catch (Exception exception)
        {
            failure = exception;
        }

        Complete();
        try
        {
            // The PipeWriter of a stream keeps what a cancelled flush did not write, and would wait for the client again to write
            // it. An error makes it drop that. A Pipe has already passed everything on, so its reader never sees the error.
            var isCutOff = _isAborted && output is { CanGetUnflushedBytes: true, UnflushedBytes: > 0 };
            await output.CompleteAsync(isCutOff ? new OperationCanceledException("The connection was aborted.") : null).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            failure ??= exception;
        }

        _isWriterEnded = true;
        _wakeReadLoop();
        return failure;
    }

    private void WakeWriter()
    {
        if (_readLoopThread == Environment.CurrentManagedThreadId)
        {
            _isWakeDeferred = true;
        }
        else if (!_writerSignal.Set())
        {
            _isWakeLost = true;
        }
    }

    private static TransferQueue.Item CreateItem(in LinkTransfer transfer)
    {
        byte[]? head = null;
        var headLength = transfer.DeliveryTag.Length + transfer.Prefix.Length;
        if (headLength > 0)
        {
            AllocationFaults.BeforeAllocation();
            head = ArrayPool<byte>.Shared.Rent(headLength);
            transfer.DeliveryTag.CopyTo(head);
            transfer.Prefix.CopyTo(head.AsSpan(transfer.DeliveryTag.Length));
        }

        return new TransferQueue.Item
        {
            Head = head,
            TagLength = transfer.DeliveryTag.Length,
            PrefixLength = transfer.Prefix.Length,
            Payload = transfer.Payload,
            Rest = transfer.Rest,
            RestLength = transfer.Rest is null ? 0 : transfer.RestLength,
            MessageFormat = transfer.MessageFormat,
            Settled = transfer.Settled,
            IsCounted = transfer.Settled || transfer.CountsWhileQueued,
            MessageCount = transfer.MessageCount,
        };
    }

    /// <summary>
    /// Returns what a delivery keeps in memory. That can be more than its length: the payload is a slice that keeps its
    /// whole array, with the sections that the prefix replaces, and the array from the pool can be larger than its content.
    /// </summary>
    private static long GetCost(in TransferQueue.Item item)
    {
        var payload = MemoryMarshal.TryGetArray(item.Payload, out var segment) ? segment.Array!.Length : item.Payload.Length;
        return (long)payload + item.RestLength + (item.Head?.Length ?? 0) + CountedDeliveryCost;
    }

    private static void WriteTransfer(PipeWriter output, in Pick pick)
    {
        var item = pick.Item;
        var span = output.GetSpan(MaxTransferOverhead);
        var writer = new AmqpWriter(span[FrameReader.HeaderSize..MaxTransferOverhead]);
        var tag = item.Head.AsSpan(0, item.TagLength);

        // The later frames have neither an id nor a tag: the Python SDK starts a new delivery when it sees an id.
        new AmqpTransfer
        {
            Handle = pick.Handle,
            DeliveryId = pick.DeliveryId,
            DeliveryTag = pick.IsFirst ? tag : default(AmqpOptionalBytes),
            MessageFormat = pick.IsFirst ? item.MessageFormat : null,
            Settled = item.Settled,
            More = !pick.IsLast,
        }.WriteTo(ref writer);

        var headerLength = FrameReader.HeaderSize + (int)writer.BytesWritten;
        FrameBuffer.WriteHeader(span, headerLength + pick.Count, FrameType.Amqp, pick.Channel);
        output.Advance(headerLength);

        var fromPrefix = Math.Clamp(item.PrefixLength - pick.Offset, 0, pick.Count);
        if (fromPrefix > 0)
        {
            output.Write(item.Head.AsSpan(item.TagLength + pick.Offset, fromPrefix));
        }

        if (pick.Count > fromPrefix)
        {
            var start = pick.Offset + fromPrefix - item.PrefixLength;
            var count = pick.Count - fromPrefix;
            if (item.IsLarge)
            {
                WriteLarge(output, pick, start, count);
            }
            else
            {
                output.Write(item.Payload.Span.Slice(start, count));
            }
        }

        if (pick.IsLast && item.Head is { } head)
        {
            ArrayPool<byte>.Shared.Return(head);
        }
    }

    /// <summary>Writes a part of a payload that is not in one block.</summary>
    private static void WriteLarge(PipeWriter output, in Pick pick, int start, int count)
    {
        var item = pick.Item;
        var fromPayload = Math.Clamp(item.Payload.Length - start, 0, count);
        if (fromPayload > 0)
        {
            output.Write(item.Payload.Span.Slice(start, fromPayload));
            start += fromPayload;
            count -= fromPayload;
        }

        var index = item.Rest!.RunningIndex + start - item.Payload.Length;
        for (var segment = pick.Rest; count > 0; segment = segment!.Next)
        {
            var available = segment!.Memory.Span[(int)Math.Min(index - segment.RunningIndex, segment.Memory.Length)..];
            var written = Math.Min(available.Length, count);
            output.Write(available[..written]);
            index += written;
            count -= written;
        }
    }

    /// <summary>Writes about as much as one flush should have. Returns false when there was nothing to write.</summary>
    private bool WriteQueued(PipeWriter output)
    {
        var written = 0;
        while (written < FlushThreshold)
        {
            ArraySegment<byte> control;
            int count;
            bool hasMoreControl;
            bool wake;
            var writeHeartbeat = false;
            lock (_lock)
            {
                // The control frames come first, and in the same step as the transfers. A flow frame therefore reports
                // exactly the transfers that are written before it.
                control = _control.Take();
                _dispositions.Reset();
                wake = _isControlFull;
                _isControlFull = false;
                count = PickTransfers(FlushThreshold - written - control.Count);
                wake |= LeaveHighWaterMark();
                wake |= (_hasFreedUnsettled || _hasFreedLarge) && _refused.Count > 0;
                _hasFreedUnsettled = false;
                _hasFreedLarge = false;
                hasMoreControl = _control.Length > 0;
                if (_isHeartbeatDue)
                {
                    _isHeartbeatDue = false;
                    writeHeartbeat = written == 0 && control.Count == 0 && count == 0 && !hasMoreControl;
                }
            }

            if (wake)
            {
                _wakeReadLoop();
            }

            if (writeHeartbeat)
            {
                FrameBuffer.WriteHeader(output.GetSpan(FrameReader.HeaderSize), FrameReader.HeaderSize, FrameType.Amqp, channel: 0);
                output.Advance(FrameReader.HeaderSize);
                written += FrameReader.HeaderSize;
            }

            if (control.Count > 0)
            {
                output.Write(control.AsSpan());
                written += control.Count;
            }

            if (control.Array!.Length > 0)
            {
                ArrayPool<byte>.Shared.Return(control.Array);
            }

            for (var i = 0; i < count; i++)
            {
                ref var pick = ref _picks![i];
                WriteTransfer(output, pick);
                if (pick.IsFirst && pick.Item.MessageCount > 0 && pick.Queue.Observer is { CountsDeliveries: true })
                {
                    CountDeliveries(pick.Queue, pick.Item.MessageCount);
                }

                if (pick.DeliveryId is { } deliveryId)
                {
                    // Not when the link accepts the delivery, because the broker then holds an entity lock.
                    LinkLog.Delivered(_logger, _connectionId, pick.Channel, pick.Handle, deliveryId, pick.Item.Length);
                }

                written += pick.Count + MaxTransferOverhead;

                // Release the payload.
                pick = default;
            }

            if (control.Count == 0 && count == 0 && !hasMoreControl)
            {
                break;
            }
        }

        return written > 0;
    }

    private void CountDeliveries(TransferQueue queue, int count)
    {
        if (queue.UnreportedDeliveries == 0)
        {
            (_unreported ??= []).Add(queue);
        }

        queue.UnreportedDeliveries += count;
    }

    /// <summary>Tells the observers what the next flush sends. Called without the lock.</summary>
    private void ReportDeliveries()
    {
        if (_unreported is not { Count: > 0 } queues)
        {
            return;
        }

        foreach (var queue in queues)
        {
            var count = queue.UnreportedDeliveries;
            queue.UnreportedDeliveries = 0;
            queue.Observer!.OnDelivered(count);
        }

        queues.Clear();
    }

    /// <summary>Takes the next transfer frames, one for each link in turn.</summary>
    private int PickTransfers(int budget)
    {
        var count = 0;
        while (count < MaxPicks && budget > 0 && _ready.TryDequeue(out var queue))
        {
            if (!_items.TryPeek(queue, out var item))
            {
                // The items were dropped.
                queue.IsScheduled = false;
                continue;
            }

            if (item.Trailing is { } trailing)
            {
                _items.Dequeue(queue);
                if (ReferenceEquals(trailing, queue.LastFlow))
                {
                    queue.LastFlow = null;
                }

                Reschedule(queue);
                AppendTrailing(queue, trailing);

                // It has to be written before the transfers that would be picked next.
                break;
            }

            var session = queue.Session;
            if (session.RemoteWindow == 0)
            {
                session.Parked.Add(queue);
                continue;
            }

            var pick = CreatePick(queue, item);
            _picks ??= new Pick[MaxPicks];
            _picks[count++] = pick;
            budget -= pick.Count + MaxTransferOverhead;
            session.OnTransferSent();
            if (!item.IsLarge)
            {
                _queuedBytes -= pick.Count;
            }

            if (pick.IsLast)
            {
                _items.Dequeue(queue);
                queue.Offset = 0;
                if (item.IsLarge)
                {
                    queue.RestPosition = null;
                    _hasLarge = false;
                    _hasFreedLarge = true;
                }

                session.QueuedDeliveries--;
                _queuedDeliveries--;
                if (item.IsCounted)
                {
                    _counted.Change(-GetCost(item));
                }
            }
            else
            {
                queue.Offset += pick.Count;
                if (item.IsLarge)
                {
                    queue.RestPosition = FindSegment(item, pick.Rest!, queue.Offset);
                }
            }

            Reschedule(queue);
        }

        return count;
    }

    private Pick CreatePick(TransferQueue queue, in TransferQueue.Item item)
    {
        var session = queue.Session;
        var room = Math.Min(_maxFrameSize, MaxTransferFrameSize) - MaxTransferOverhead;
        var isFirst = !queue.IsStarted;
        uint? deliveryId = null;
        if (isFirst)
        {
            deliveryId = session.NextDeliveryId;
            session.NextDeliveryId = unchecked(session.NextDeliveryId + 1);
            queue.DeliveryCount = unchecked(queue.DeliveryCount + 1);
            var wasFull = session.IsUnsettledFull;
            if (!item.Settled)
            {
                session.QueuedUnsettled--;
            }

            queue.OnDeliveryStarted(deliveryId.Value, item.Head.AsSpan(0, item.TagLength), item.Settled);

            // A link that has ended does not track the delivery.
            _hasFreedUnsettled |= wasFull && !session.IsUnsettledFull;
        }

        var remaining = item.Length - queue.Offset;
        queue.IsStarted = remaining > room;
        return new Pick
        {
            Queue = queue,
            Item = item,
            Channel = session.Channel,
            Handle = queue.Handle,
            DeliveryId = deliveryId,
            IsFirst = isFirst,
            IsLast = remaining <= room,
            Offset = queue.Offset,
            Count = Math.Min(remaining, room),
            Rest = queue.RestPosition ?? item.Rest,
        };
    }

    /// <summary>Returns the segment with the byte at an offset of a delivery, at or after a segment that is not behind it.</summary>
    private static ReadOnlySequenceSegment<byte> FindSegment(
        in TransferQueue.Item item, ReadOnlySequenceSegment<byte> segment, int offset)
    {
        var index = item.Rest!.RunningIndex + offset - item.PrefixLength - item.Payload.Length;
        while (segment.RunningIndex + segment.Memory.Length <= index && segment.Next is { } next)
        {
            segment = next;
        }

        return segment;
    }

    // Counting whole deliveries is enough to keep them out of the outbox while the window is closed. The writer checks the
    // window again for every frame.
    private bool CanAccept(SessionWindow session, bool isUnsettled, bool isLarge) =>
        !_isAboveMark && !(isLarge && _hasLarge) && session.RemoteWindow > (uint)session.QueuedDeliveries
        && !(isUnsettled && session.MustWaitForUnsettled(this));

    private void Schedule(TransferQueue queue)
    {
        if (!queue.IsScheduled)
        {
            AllocationFaults.BeforeAllocation();
            _ready.Enqueue(queue);
            queue.IsScheduled = true;
        }
    }

    private void Reschedule(TransferQueue queue)
    {
        queue.IsScheduled = queue.ItemCount > 0;
        if (queue.IsScheduled)
        {
            _ready.Enqueue(queue);
        }
    }

    private void AppendFlow(SessionWindow session, LinkFlow? link)
    {
        var flow = new AmqpFlow
        {
            NextIncomingId = session.NextIncomingId,
            IncomingWindow = SessionWindow.Size,
            NextOutgoingId = session.NextOutgoingId,
            OutgoingWindow = SessionWindow.Size,
            Handle = link?.Handle,
            DeliveryCount = link?.DeliveryCount,
            LinkCredit = link?.LinkCredit,
            Drain = link?.Drain ?? false,
        };
        session.OnFlowSent();
        _control.TryAppend(FrameType.Amqp, session.Channel, flow, _maxFrameSize);
    }

    private void AppendTrailing(TransferQueue queue, TrailingFrame frame)
    {
        switch (frame)
        {
            case TrailingFrame.Flow flow:
                queue.DeliveryCount = flow.Link.DeliveryCount;
                AppendFlow(queue.Session, flow.Link);
                break;
            case TrailingFrame.Detach detach:
                queue.IsDetachSent = true;
                AppendError(queue.Session.Channel, new ErrorFrame(AmqpDescriptor.Detach, detach.Error, queue.Handle));
                break;
        }
    }

    private void AppendError(ushort channel, ErrorFrame frame)
    {
        if (!_control.TryAppend(FrameType.Amqp, channel, frame, _maxFrameSize))
        {
            _control.TryAppend(FrameType.Amqp, channel, frame.WithoutDescription(), _maxFrameSize);
        }
    }

    private void UpdateControlFull()
    {
        if (_control.Length >= ControlLimit)
        {
            _isControlFull = true;
        }
    }

    /// <summary>Accepts deliveries again when half of the mark is left. Returns whether a link waits for that.</summary>
    private bool LeaveHighWaterMark()
    {
        if (!_isAboveMark || _queuedBytes > HighWaterBytes / 2 || _queuedDeliveries > HighWaterDeliveries / 2)
        {
            return false;
        }

        _isAboveMark = false;
        return _refused.Count > 0;
    }

    /// <summary>Forgets the items of a queue. It stays in the turn list until its next turn.</summary>
    /// <remarks>
    /// The pooled arrays are left to the garbage collector, because the writer may still be reading the first one.
    /// </remarks>
    private void DropItems(TransferQueue queue)
    {
        // The first delivery is no longer counted as queued once it has started.
        var isStarted = queue.IsStarted;
        while (_items.TryPeek(queue, out var item))
        {
            _items.Dequeue(queue);
            if (item.Trailing is null)
            {
                if (item.IsLarge)
                {
                    _hasLarge = false;
                }
                else
                {
                    _queuedBytes -= item.Length - queue.Offset;
                }

                // Only the first item can have one.
                queue.Offset = 0;
                _queuedDeliveries--;
                queue.Session.QueuedDeliveries--;
                if (!item.Settled && !isStarted)
                {
                    queue.Session.QueuedUnsettled--;
                }

                // DropAll has given back everything before the connection was sealed.
                if (item.IsCounted && !_isSealed)
                {
                    _counted.Change(-GetCost(item));
                }
            }

            isStarted = false;
        }

        queue.RestPosition = null;
        queue.IsStarted = false;
        queue.LastFlow = null;
    }

    private void DropSession(SessionWindow session)
    {
        foreach (var queue in session.Parked)
        {
            DropItems(queue);
        }

        session.Parked.Clear();
        for (var i = _ready.Count; i > 0; i--)
        {
            var queue = _ready.Dequeue();
            if (queue.Session == session)
            {
                DropItems(queue);
            }
            else
            {
                _ready.Enqueue(queue);
            }
        }

        // Not with RemoveAll, which needs a delegate: a session has to end also when there is no memory.
        var kept = 0;
        for (var i = 0; i < _refused.Count; i++)
        {
            if (_refused[i].Session != session)
            {
                _refused[kept++] = _refused[i];
            }
        }

        _refused.RemoveRange(kept, _refused.Count - kept);
    }

    private void DropAll()
    {
        // The sessions end together with the connection. StopSession corrects the counts that still matter then.
        _ready.Clear();
        _refused.Clear();
        _queuedBytes = 0;
        _queuedDeliveries = 0;
        _hasLarge = false;
        _counted.Clear();
        _isHeartbeatDue = false;
    }

    private bool IsFinished()
    {
        lock (_lock)
        {
            return _isCompleted && _control.Length == 0;
        }
    }

    /// <summary>One transfer frame that the writer has taken from a queue.</summary>
    private readonly struct Pick
    {
        public TransferQueue Queue { get; init; }

        public TransferQueue.Item Item { get; init; }

        public ushort Channel { get; init; }

        public uint Handle { get; init; }

        public uint? DeliveryId { get; init; }

        public bool IsFirst { get; init; }

        public bool IsLast { get; init; }

        /// <summary>The position in the prefix and the payload together.</summary>
        public int Offset { get; init; }

        public int Count { get; init; }

        /// <summary>For a delivery that is not in one block: a segment at or before the first byte that comes from there.</summary>
        public ReadOnlySequenceSegment<byte>? Rest { get; init; }
    }
}

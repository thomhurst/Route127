namespace Route127.Azure.Broker;

/// <summary>
/// Moves messages out of one source, one at a time and in order. Runs on the thread pool, so that a sender never waits for it. An
/// idle one has no task and no running timer.
/// </summary>
/// <remarks>
/// It claims a message under the lock of the source, delivers it without that lock, and then takes the lock again to remove it.
/// It therefore needs one entity lock at a time, also when entities forward to each other in a circle. All state is in memory, so
/// nothing can stop it between two steps and deliver a message twice.
/// <para>
/// When there is no memory for a step, it returns the message and waits, as when the destination has no room. When there is no memory
/// for that either, it keeps the message and starts the next run with it. It does the same with a message that some subscriptions can
/// have already: the next run then only dead-letters it, so that nobody gets it twice.
/// </para>
/// </remarks>
internal abstract class Forwarder : IThreadPoolWorkItem
{
    // How many messages one run handles before other work of the thread pool gets a turn.
    private const int GroupSize = 100;

    private static readonly TimeSpan FirstRetry = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan LastRetry = TimeSpan.FromSeconds(30);

    // A request for the timer to ring at once, for code that has no time because it holds a lock.
    private const long Now = 0;

    private readonly Lock _lock;
    private readonly LockTimer _retryTimer;
    private readonly string _sourcePath;
    private readonly ReasonLog _reasonLog;

    // These four change under the lock of the source. The last one is the message that the next run starts with.
    private ForwarderState _state;
    private bool _hasNewSettings;
    private TimeSpan _nextRetry = FirstRetry;
    private Claim _kept;

    /// <summary>Creates a forwarder that does nothing until <see cref="Wake"/>.</summary>
    /// <param name="forwarding">Delivers the messages.</param>
    /// <param name="sourceLock">The lock of the source.</param>
    /// <param name="sourcePath">The path of the source, for the log.</param>
    /// <param name="reasonLog">Learns why the reason of a failure could not be added.</param>
    protected Forwarder(Forwarding forwarding, Lock sourceLock, string sourcePath, ReasonLog reasonLog)
    {
        Forwarding = forwarding;
        _sourcePath = sourcePath;
        _reasonLog = reasonLog;
        _lock = sourceLock;
        _retryTimer = new LockTimer(forwarding.RetryClock, Retry, forwarding.TimerRetries);
    }

    private enum ForwarderState : byte
    {
        Idle,

        /// <summary>It runs, or is in the queue of the thread pool.</summary>
        Running,

        /// <summary>The timer runs it again, or memory that is freed.</summary>
        Waiting,
    }

    protected Forwarding Forwarding { get; }

    /// <summary>
    /// Runs the forwarder soon, unless it runs already or waits to try again. Called under the lock of the source when it has a
    /// message to forward, and followed by <see cref="UpdateTimer"/>, which tries again when there was no memory to queue it.
    /// </summary>
    public void Wake()
    {
        if (_state == ForwarderState.Idle)
        {
            Start(Now);
        }
    }

    /// <summary>
    /// Ends a wait, and stops an attempt that runs now from starting one, because the destination can be another one now. Called
    /// under the lock of the source, and followed by <see cref="Wake"/> if it has a message, and by <see cref="UpdateTimer"/>.
    /// </summary>
    public void OnSettingsChanged()
    {
        _hasNewSettings = true;
        EndWait();
        if (_kept.IsHeld)
        {
            // Nobody else returns it, wherever the messages go now.
            Wake();
        }
    }

    /// <summary>
    /// Ends a wait, and forgets the message that it kept, because the source is deleted. Called under the lock of the source, and
    /// followed by <see cref="UpdateTimer"/>.
    /// </summary>
    public void Stop()
    {
        _kept = default;
        EndWait();
    }

    private void EndWait()
    {
        // Whatever the state is: it stays there when the timer ends a wait.
        Forwarding.MemoryWaiters.Remove(this);
        _nextRetry = FirstRetry;
        if (_state == ForwarderState.Waiting)
        {
            _state = ForwarderState.Idle;
            _retryTimer.Request(LockTimer.Never);
        }
    }

    /// <summary>Passes a change to the timer. Called without any broker lock.</summary>
    public void UpdateTimer() => _retryTimer.Apply();

    /// <summary>Tries again without waiting for the timer. Called by <see cref="MemoryWaiters"/>, without a lock.</summary>
    public void OnMemoryReturned()
    {
        lock (_lock)
        {
            if (_state == ForwarderState.Waiting)
            {
                StartAfterWait(Now);
            }
        }

        UpdateTimer();
    }

    /// <summary>Forwards messages until there is none, or until it is the turn of other work.</summary>
    public void Execute()
    {
        var claim = new Claim { HasTurn = true };
        try
        {
            FinishKept(ref claim);
            for (var i = 0; i < GroupSize; i++)
            {
                if (!TryClaimNext(ref claim) || !Forward(ref claim))
                {
                    return;
                }
            }
        }
        catch (OutOfMemoryException exception)
        {
            // This runs on the thread pool, where it would end the process.
            BrokerLog.ForwarderFailed(Forwarding.Logger, exception, _sourcePath);
            WaitAfterFailure(claim);
            return;
        }

        if (!Forwarding.TryQueue(this))
        {
            WaitAfterFailure(claim);
        }
    }

    /// <summary>
    /// Whether the source had a message that expires. Never false again after it was true. Read with and without the lock of the
    /// source.
    /// </summary>
    protected abstract bool CanExpire { get; }

    /// <summary>
    /// Claims the next message, or returns false when there is none. Called under the lock of the source, and followed by
    /// <see cref="UpdateSourceTimers"/> when <see cref="CanExpire"/> was true.
    /// </summary>
    /// <param name="now">The time in UTC ticks, or 0 when <see cref="CanExpire"/> was false.</param>
    /// <param name="transfer">The message.</param>
    protected abstract bool TryClaim(long now, out ClaimedMessage transfer);

    /// <summary>
    /// Removes a claimed message that was delivered. Does nothing when the source was deleted. Called under the lock of the source.
    /// </summary>
    protected abstract void Remove(in ClaimedMessage transfer);

    /// <summary>
    /// Makes a claimed message available again at its place. Returns false when the source was deleted. Called under the lock of the
    /// source, and followed by <see cref="UpdateSourceTimers"/>.
    /// </summary>
    protected abstract bool Return(in ClaimedMessage transfer, long now);

    /// <summary>
    /// Passes changes to the timers of the source, which include that of this forwarder. Called without any broker lock.
    /// </summary>
    protected abstract void UpdateSourceTimers();

    /// <summary>
    /// Moves a claimed message to a subqueue. Returns false when it did not move, for example because the source was deleted.
    /// Called without a lock.
    /// </summary>
    /// <param name="transfer">The message.</param>
    /// <param name="message">The message with the reason.</param>
    /// <param name="isUndeliverable">The value of <see cref="TransferFailure.IsUndeliverable"/>.</param>
    protected abstract bool Fail(in ClaimedMessage transfer, EncodedMessage message, bool isUndeliverable);

    /// <summary>Claims the next message. Returns false, and becomes idle, when there is none. Called without a lock.</summary>
    private bool TryClaimNext(ref Claim claim)
    {
        while (true)
        {
            // Most sources have no message that expires, and then need no time.
            var canExpire = CanExpire;
            var now = canExpire ? Forwarding.GetNow() : 0;
            bool isClaimed;
            lock (_lock)
            {
                if (!canExpire && CanExpire)
                {
                    // The first message that expires came before the lock was taken. The clock is not read under it, so start again.
                    continue;
                }

                isClaimed = TryClaim(now, out claim.Transfer);
                claim.IsHeld = isClaimed;
                if (isClaimed)
                {
                    _hasNewSettings = false;
                }
                else
                {
                    _state = ForwarderState.Idle;
                    claim.HasTurn = false;
                }
            }

            if (canExpire)
            {
                // Dead-letters the expired messages that the claim met.
                UpdateSourceTimers();
            }

            return isClaimed;
        }
    }

    /// <summary>Handles one claimed message. Returns false when this run ends.</summary>
    private bool Forward(ref Claim claim)
    {
        ref readonly var transfer = ref claim.Transfer;

        // A message with too many hops fails without a look at the memory.
        var hop = Math.Min(transfer.Values.HopCount + 1, Forwarding.MaxHops);
        var memoryVersion = Forwarding.MemoryWaiters.GetVersion(hop);
        var isMemoryUsed = Forwarding.Memory.IsAboveLimit;
        var error = Forwarding.Deliver(transfer, _sourcePath, out var failure);
        if (error.Code == BrokerErrorCode.ServerBusy)
        {
            WaitAndRetry(ref claim, hop, memoryVersion, isMemoryUsed || Forwarding.Memory.IsAboveLimit);

            return false;
        }

        // Sending again could deliver the message twice, unless the destination refused it. Then it goes back when there is no memory to
        // dead-letter it.
        if (error.IsSuccess)
        {
            claim.IsHeld = false;
        }
        else
        {
            claim.Failure = failure.IsPartlySent ? failure : null;
            Fail(ref claim, failure);
        }

        lock (_lock)
        {
            _nextRetry = FirstRetry;
            if (error.IsSuccess)
            {
                Remove(transfer);
            }
        }

        if (error.IsSuccess)
        {
            BrokerLog.Forwarded(Forwarding.Logger, transfer.Number, _sourcePath, transfer.Destination);
        }

        return true;
    }

    /// <summary>Moves a claimed message to a subqueue. It stays claimed when there is no memory for that.</summary>
    private void Fail(ref Claim claim, in TransferFailure failure)
    {
        ref readonly var transfer = ref claim.Transfer;
        if (Fail(transfer, Forwarding.AddReason(transfer.Message, failure, _reasonLog), failure.IsUndeliverable))
        {
            BrokerLog.ForwardingFailed(Forwarding.Logger, transfer.Number, _sourcePath, transfer.Destination, failure.Reason);
        }

        claim.IsHeld = false;
        claim.Failure = null;
    }

    /// <summary>Does what an earlier run had no memory for: returns its message, or dead-letters it. Called without a lock.</summary>
    private void FinishKept(ref Claim claim)
    {
        lock (_lock)
        {
            if (!_kept.IsHeld)
            {
                return;
            }

            claim = _kept;
            _kept = default;
        }

        if (claim.Failure is { } failure)
        {
            Fail(ref claim, failure);
            return;
        }

        var now = Forwarding.GetNow();
        lock (_lock)
        {
            Return(claim.Transfer, now);
            claim.IsHeld = false;
        }

        UpdateSourceTimers();
    }

    /// <summary>Returns a message that its destination has no memory for, and tries again later.</summary>
    /// <param name="claim">The message.</param>
    /// <param name="hop">The value of <see cref="ForwardingCredit.Hop"/>.</param>
    /// <param name="memoryVersion">The value of <see cref="MemoryWaiters.GetVersion"/> before the attempt.</param>
    /// <param name="isMemoryUsed">
    /// Whether usage was above the limit. If not, another forward was above it for a moment. Only the timer then tries again: two
    /// attempts can each go above the limit and back, and would otherwise wake each other without end.
    /// </param>
    private void WaitAndRetry(ref Claim claim, int hop, int memoryVersion, bool isMemoryUsed)
    {
        var now = Forwarding.GetNow();
        var retryNow = Forwarding.RetryClock.GetUtcNow().UtcTicks;
        lock (_lock)
        {
            // First, because it can fail for lack of memory. The run then still has its turn.
            var isReturned = Return(claim.Transfer, now);
            claim.IsHeld = false;
            if (!isReturned)
            {
                _state = ForwarderState.Idle;
                Stop();
            }
            else if (_hasNewSettings || (isMemoryUsed && !Forwarding.MemoryWaiters.Add(this, hop, memoryVersion)))
            {
                // The answer can be that of an old destination, or memory was freed during the attempt.
                Start(retryNow + FirstRetry.Ticks);
            }
            else
            {
                _state = ForwarderState.Waiting;
                _retryTimer.Request(retryNow + _nextRetry.Ticks);
                _nextRetry = _nextRetry * 2 < LastRetry ? _nextRetry * 2 : LastRetry;
            }

            claim.HasTurn = false;
        }

        // A receiver can have locked the message as soon as it was back.
        UpdateSourceTimers();
    }

    /// <summary>The callback of the timer. It can ring early, and then sets the timer again.</summary>
    private void Retry()
    {
        var now = Forwarding.RetryClock.GetUtcNow().UtcTicks;
        lock (_lock)
        {
            if (_state == ForwarderState.Waiting)
            {
                if (now < _retryTimer.RequestedTicks)
                {
                    _retryTimer.Request(_retryTimer.RequestedTicks);
                }
                else
                {
                    StartAfterWait(now + FirstRetry.Ticks);
                }
            }
        }

        UpdateTimer();
    }

    private void StartAfterWait(long retryTicks)
    {
        _retryTimer.Request(LockTimer.Never);
        Start(retryTicks);
    }

    /// <summary>
    /// Runs the forwarder soon. Called under the lock of the source, and followed by <see cref="UpdateTimer"/>.
    /// </summary>
    /// <param name="retryTicks">When the timer tries again if there is no memory to queue it, in UTC ticks of the retry clock.</param>
    private void Start(long retryTicks)
    {
        // First, because it can run before this returns.
        _state = ForwarderState.Running;
        if (!Forwarding.TryQueue(this))
        {
            _state = ForwarderState.Waiting;
            _retryTimer.Request(retryTicks);
        }
    }

    /// <summary>
    /// Returns the claimed message, if there is one, or keeps it for the next run, and tries again later. Never throws for a lack of
    /// memory.
    /// </summary>
    private void WaitAfterFailure(in Claim claim)
    {
        try
        {
            var now = Forwarding.GetNow();
            var retryNow = Forwarding.RetryClock.GetUtcNow().UtcTicks;
            lock (_lock)
            {
                // Otherwise another run can have started, or the source was deleted.
                if (claim.HasTurn)
                {
                    _state = ForwarderState.Waiting;
                    _retryTimer.Request(retryNow + FirstRetry.Ticks);
                }

                if (claim.IsHeld)
                {
                    _kept = claim;
                    if (claim.Failure is null)
                    {
                        if (!Return(claim.Transfer, now))
                        {
                            Stop();
                        }

                        _kept = default;
                    }
                }
            }

            UpdateSourceTimers();
        }
        catch (OutOfMemoryException exception)
        {
            BrokerLog.ReturningFailed(Forwarding.Logger, exception, claim.Transfer.Number, _sourcePath);
        }

        UpdateTimer();
    }

    /// <summary>The message that a run works on.</summary>
    private struct Claim
    {
        public ClaimedMessage Transfer;

        /// <summary>Whether the message has to go back when the run fails.</summary>
        public bool IsHeld;

        /// <summary>
        /// Why the message has to be dead-lettered instead, because some subscriptions can have it already. Otherwise null.
        /// </summary>
        public TransferFailure? Failure;

        /// <summary>Whether the run is the only one. Afterwards, the next one can start before it has returned.</summary>
        public bool HasTurn;
    }
}

/// <summary>Forwards the ready messages of a queue, a subscription or a dead-letter subqueue.</summary>
internal sealed class EntityForwarder(Forwarding forwarding, MessageEntity source)
    : Forwarder(forwarding, source.SyncRoot, source.Path, source.ReasonLog)
{
    protected override bool CanExpire => source.CanExpire;

    protected override bool TryClaim(long now, out ClaimedMessage transfer) => source.TryClaimTransfer(now, out transfer);

    protected override void Remove(in ClaimedMessage transfer) => source.RemoveTransferred(transfer.Number);

    protected override bool Return(in ClaimedMessage transfer, long now) => source.ReturnTransfer(transfer.Number, now);

    protected override void UpdateSourceTimers() => source.UpdateTimers();

    protected override bool Fail(in ClaimedMessage transfer, EncodedMessage message, bool isUndeliverable) =>
        source.FailTransfer(transfer.Number, message, isUndeliverable, Forwarding.GetNow());
}

using System.Buffers;
using Route127.Amqp.Server;

namespace Route127.Testing;

/// <summary>A <see cref="LinkTransfer"/> with copies of the spans that the engine would copy.</summary>
public sealed record RecordedTransfer(byte[] DeliveryTag, uint MessageFormat, bool Settled, byte[] Prefix, ReadOnlyMemory<byte> Payload)
{
    /// <inheritdoc cref="LinkTransfer.MessageCount"/>
    public int MessageCount { get; init; } = 1;

    /// <inheritdoc cref="LinkTransfer.CountsWhileQueued"/>
    public bool CountsWhileQueued { get; init; }
}

/// <summary>A <see cref="DeliveryOutcome"/> with copies of its spans.</summary>
public sealed record RecordedOutcome(OutcomeKind Kind, bool UndeliverableHere, AmqpErrorInfo? Error, byte[] EncodedInfo, byte[] TransactionId)
{
    internal static RecordedOutcome From(in DeliveryOutcome outcome) =>
        new(outcome.Kind, outcome.UndeliverableHere, outcome.Error, outcome.EncodedInfo.ToArray(), outcome.TransactionId.ToArray());
}

/// <summary>A call to <see cref="IAmqpLink.Settle"/>.</summary>
public sealed record RecordedSettlement(uint DeliveryId, RecordedOutcome Outcome);

/// <summary>
/// Records what the protocol layer does with a link. Like a real link, it starts without credit and does nothing after it was
/// detached. It never calls the endpoint: a test does that itself.
/// </summary>
public sealed class FakeAmqpLink : IAmqpLink
{
    private readonly Lock _lock = new();
    private readonly List<RecordedTransfer> _transfers = [];
    private readonly List<RecordedSettlement> _settlements = [];
    private uint _credit;
    private bool _isWritable = true;
    private uint _grantedCredit;
    private int _completedDrains;
    private bool _isDetached;
    private AmqpErrorInfo? _detachError;

    /// <summary>The number of transfers that the link still accepts. Each one uses one.</summary>
    public uint Credit
    {
        get { lock (_lock) { return _credit; } }
        set { lock (_lock) { _credit = value; } }
    }

    /// <summary>False simulates a full outbox or a closed session window.</summary>
    public bool IsWritable
    {
        get { lock (_lock) { return _isWritable; } }
        set { lock (_lock) { _isWritable = value; } }
    }

    /// <summary>The accepted transfers, without those that were refused.</summary>
    public IReadOnlyList<RecordedTransfer> Transfers
    {
        get { lock (_lock) { return [.. _transfers]; } }
    }

    public IReadOnlyList<RecordedSettlement> Settlements
    {
        get { lock (_lock) { return [.. _settlements]; } }
    }

    /// <summary>The sum of all <see cref="GrantCredit"/> calls.</summary>
    public uint GrantedCredit
    {
        get { lock (_lock) { return _grantedCredit; } }
    }

    public int CompletedDrains
    {
        get { lock (_lock) { return _completedDrains; } }
    }

    public bool IsDetached
    {
        get { lock (_lock) { return _isDetached; } }
    }

    public AmqpErrorInfo? DetachError
    {
        get { lock (_lock) { return _detachError; } }
    }

    public bool TrySend(in LinkTransfer transfer)
    {
        lock (_lock)
        {
            if (_isDetached || !_isWritable || _credit == 0)
            {
                return false;
            }

            _credit--;
            _transfers.Add(new RecordedTransfer(
                transfer.DeliveryTag.ToArray(), transfer.MessageFormat, transfer.Settled, transfer.Prefix.ToArray(), Join(transfer))
            {
                MessageCount = transfer.MessageCount,
                CountsWhileQueued = transfer.CountsWhileQueued,
            });
            return true;
        }
    }

    /// <summary>Returns the whole payload. One that is not in one block is copied, which a real link never does.</summary>
    private static ReadOnlyMemory<byte> Join(in LinkTransfer transfer)
    {
        if (transfer.Rest is null)
        {
            return transfer.Payload;
        }

        var payload = new ArrayBufferWriter<byte>(transfer.Payload.Length + transfer.RestLength);
        payload.Write(transfer.Payload.Span);
        for (var segment = transfer.Rest; segment is not null; segment = segment.Next)
        {
            payload.Write(segment.Memory.Span);
        }

        return payload.WrittenMemory;
    }

    public void Settle(uint deliveryId, in DeliveryOutcome outcome)
    {
        lock (_lock)
        {
            if (!_isDetached)
            {
                _settlements.Add(new RecordedSettlement(deliveryId, RecordedOutcome.From(outcome)));
            }
        }
    }

    public void GrantCredit(uint credit)
    {
        lock (_lock)
        {
            if (!_isDetached)
            {
                _grantedCredit += credit;
            }
        }
    }

    public void CompleteDrain()
    {
        lock (_lock)
        {
            if (!_isDetached)
            {
                _credit = 0;
                _completedDrains++;
            }
        }
    }

    public void Detach(AmqpErrorInfo? error)
    {
        lock (_lock)
        {
            if (!_isDetached)
            {
                _isDetached = true;
                _detachError = error;
            }
        }
    }
}

using System.Buffers;
using Route127.Amqp;

namespace Route127.Bench.Load.Raw;

/// <summary>
/// The receiving link of a connection. It never has more messages than its concurrency under way: the credit that it gives
/// and the messages that wait for their settlement count together, as with that many receive loops of the SDK.
/// </summary>
/// <remarks>Only the read loop of the connection uses the state, after <see cref="Start"/>.</remarks>
internal sealed class RawReceiver(
    FrameOutput output, RawSession session, uint handle, string address, bool isPeekLock, int concurrency, Action<ReadOnlyMemory<byte>> onReceived)
{
    public const string LinkName = "bench-receiver";

    private readonly ArrayBufferWriter<byte> _partial = new();
    private readonly Dictionary<uint, Settling> _settling = [];
    private readonly List<Settling> _settled = [];

    /// <summary>The number that the server starts to count from. Null until its attach has arrived.</summary>
    private uint? _initialDeliveryCount;
    private uint _received;
    private uint _deliveryId;
    private bool _isDeliverySettled;

    /// <summary>The number of the last message that the credit so far allows, counted from the start of the link.</summary>
    private uint _granted;

    /// <summary>The value of <see cref="_granted"/> before the client handled the frames of the current read.</summary>
    private uint _grantedBeforeRead;
    private volatile bool _isStopped;

    public bool IsStopped => _isStopped;

    /// <summary>Opens the link and gives the first credit.</summary>
    public void Start()
    {
        var addressBytes = System.Text.Encoding.UTF8.GetBytes(address);
        Span<byte> source = new byte[RawConnection.TerminusOverhead + addressBytes.Length];
        var sourceWriter = new AmqpWriter(source);
        new AmqpSource { Address = addressBytes.AsSpan() }.WriteTo(ref sourceWriter);

        Span<byte> target = stackalloc byte[RawConnection.TerminusOverhead];
        var targetWriter = new AmqpWriter(target);
        new AmqpTarget().WriteTo(ref targetWriter);

        lock (output.Lock)
        {
            // The settle modes are those of the SDK, because the server takes the receive mode from them.
            output.Append(new AmqpAttach
            {
                Name = System.Text.Encoding.UTF8.GetBytes(LinkName),
                Handle = handle,
                IsReceiver = true,
                SenderSettleMode = isPeekLock ? AmqpSenderSettleMode.Unsettled : AmqpSenderSettleMode.Settled,
                ReceiverSettleMode = isPeekLock ? AmqpReceiverSettleMode.Second : AmqpReceiverSettleMode.First,
                Source = source[..(int)sourceWriter.BytesWritten],
                Target = target[..(int)targetWriter.BytesWritten],
            });
            GrantCredit();
        }
    }

    /// <summary>Closes the link. Messages that are still on their way are ignored.</summary>
    public void Stop()
    {
        lock (output.Lock)
        {
            _isStopped = true;
            output.Append(new AmqpDetach { Handle = handle, Closed = true });
        }
    }

    public void OnAttached(uint initialDeliveryCount) => _initialDeliveryCount = initialDeliveryCount;

    /// <summary>
    /// Remembers the credit when bytes have arrived, before their frames are handled. The server sent all of them before it
    /// could see the credit that the client gives while it handles them.
    /// </summary>
    public void OnRead() => _grantedBeforeRead = _granted;

    public void OnTransfer(in AmqpTransfer transfer, ReadOnlyMemory<byte> payload)
    {
        if (_isStopped)
        {
            return;
        }

        if (transfer.Aborted)
        {
            throw new InvalidDataException("The server aborted a message, which this client does not support.");
        }

        if (transfer.DeliveryId is { } id)
        {
            _deliveryId = id;
            _isDeliverySettled = false;
        }

        _isDeliverySettled |= transfer.Settled == true;
        if (transfer.More || _partial.WrittenCount > 0)
        {
            _partial.Write(payload.Span);
            if (transfer.More)
            {
                return;
            }

            payload = _partial.WrittenMemory;
        }

        // The count never passes the limit, so this also works after both have wrapped around. The current credit would hide
        // the error, because the client can give more after each message. Excess messages that arrive in a later read than
        // new credit look like correct ones, so not every error is found.
        if (_received == _grantedBeforeRead)
        {
            throw new InvalidDataException("The server sent more messages than the credit of the link allows.");
        }

        _received = unchecked(_received + 1);
        var body = FindBody(payload);
        if (_isDeliverySettled)
        {
            onReceived(body);
        }
        else
        {
            Complete(_deliveryId, body);
        }

        _partial.ResetWrittenCount();
        GrantCreditWhenLow();
    }

    /// <summary>Counts the messages whose settlement the server has confirmed.</summary>
    public void OnDisposition(uint first, uint last, ReadOnlySpan<byte> state)
    {
        if (RawAmqpException.FromOutcome("the completion of a message", state) is { } error)
        {
            throw error;
        }

        for (var id = first; ; id++)
        {
            if (_settling.Remove(id, out var settling))
            {
                _settled.Add(settling);
            }

            if (id == last)
            {
                break;
            }
        }

        foreach (var (bytes, length) in _settled)
        {
            if (!_isStopped)
            {
                onReceived(bytes.AsMemory(0, length));
            }

            ArrayPool<byte>.Shared.Return(bytes);
        }

        _settled.Clear();
        GrantCreditWhenLow();
    }

    /// <summary>
    /// Completes one message with a frame of its own, as the SDK does. The client does not settle it before the server has
    /// answered, because the server then says whether the lock was still valid.
    /// </summary>
    private void Complete(uint id, ReadOnlyMemory<byte> body)
    {
        var copy = ArrayPool<byte>.Shared.Rent(body.Length);
        body.CopyTo(copy);
        _settling.Add(id, new Settling(copy, body.Length));
        output.Append(new AmqpDisposition { IsReceiver = true, First = id, Settled = false, State = AmqpAccepted.Encoded });
    }

    private void GrantCreditWhenLow()
    {
        // Not for each message, because a flow frame for each would cost the server more than the messages do.
        var limit = unchecked(_received + (uint)(concurrency - _settling.Count));
        if (!_isStopped && unchecked(limit - _granted) >= (uint)Math.Max(1, concurrency / 2))
        {
            GrantCredit();
        }
    }

    private void GrantCredit()
    {
        var credit = (uint)(concurrency - _settling.Count);
        _granted = unchecked(_received + credit);
        lock (output.Lock)
        {
            if (_isStopped)
            {
                return;
            }

            output.Append(new AmqpFlow
            {
                NextIncomingId = session.NextIncomingId,
                IncomingWindow = RawSession.Window,
                NextOutgoingId = session.NextOutgoingId,
                OutgoingWindow = RawSession.Window,
                Handle = handle,

                // Part 2, section 2.7.4: not set before the attach of the server has arrived.
                DeliveryCount = unchecked(_initialDeliveryCount + _received),
                LinkCredit = credit,
            });
        }
    }

    private static ReadOnlyMemory<byte> FindBody(ReadOnlyMemory<byte> message)
    {
        var layout = SectionScanner.Scan(message.Span);
        if (layout.BodyKind == AmqpBodyKind.Data)
        {
            var reader = new AmqpReader(layout.Body.Slice(message.Span));
            reader.ReadDescriptor();
            var length = reader.ReadBinary().Length;
            if (reader.AtEnd)
            {
                return message.Slice(layout.Body.Offset + reader.Consumed - length, length);
            }
        }

        throw new InvalidDataException("A message does not have the one data section that this client sends.");
    }

    /// <summary>A pooled copy of a body whose completion the server has not confirmed.</summary>
    private readonly record struct Settling(byte[] Bytes, int Length);
}

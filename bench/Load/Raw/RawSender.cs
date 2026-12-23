using System.Buffers.Binary;
using Route127.Amqp;

namespace Route127.Bench.Load.Raw;

/// <summary>The sending link of a connection. It respects the credit of the link and the window of the AMQP session.</summary>
/// <remarks>Any thread can send. The lock of the output guards the state, so the ids follow the order of the frames.</remarks>
internal sealed class RawSender(FrameOutput output, RawSession session, uint handle)
{
    public const string LinkName = "bench-sender";

    /// <summary>More than the frame header and the performative of a transfer with a tag of 4 bytes need.</summary>
    private const int TransferOverhead = 64;

    private readonly Queue<PendingSend> _waiting = new();
    private readonly Dictionary<uint, PendingSend> _unsettled = [];

    // The server can allow more than one array can hold.
    private readonly int _maxPayload = (int)Math.Min(session.MaxFrameSize, RawConnection.MaxFrameSize) - TransferOverhead;
    private string? _address;
    private uint _nextDeliveryId;
    private uint _credit;
    private Exception? _failure;

    /// <summary>Sends one message, and completes when the server has accepted it.</summary>
    public Task SendAsync(string address, ReadOnlyMemory<byte> body)
    {
        var send = new PendingSend(body);
        lock (output.Lock)
        {
            if (_failure is not null)
            {
                return Task.FromException(_failure);
            }

            if (_address is null)
            {
                Attach(address);
            }
            else if (_address != address)
            {
                return Task.FromException(new NotSupportedException(
                    $"This connection sends to {_address} already, and the raw client has one sending link."));
            }

            _waiting.Enqueue(send);
            SendWaiting();
        }

        return send.Task;
    }

    /// <summary>Applies the state of the AMQP session, and that of the link when the frame has it.</summary>
    public void OnFlow(in AmqpFlow flow, bool isForLink)
    {
        lock (output.Lock)
        {
            // Part 2, sections 2.5.6 and 2.6.7. The ids wrap around. The delivery ids and the delivery count both start at 0.
            session.OutgoingWindow = Subtract(
                flow.IncomingWindow, unchecked(session.NextOutgoingId - (flow.NextIncomingId ?? RawSession.InitialOutgoingId)));
            if (isForLink && flow.LinkCredit is { } credit)
            {
                _credit = Subtract(credit, unchecked(_nextDeliveryId - (flow.DeliveryCount ?? 0)));
            }

            SendWaiting();
        }
    }

    public void OnDisposition(uint first, uint last, ReadOnlySpan<byte> state)
    {
        var error = RawAmqpException.FromOutcome("a message", state);
        lock (output.Lock)
        {
            for (var id = first; ; id++)
            {
                // The continuations run on other threads, so none of them runs under the lock.
                if (_unsettled.Remove(id, out var send))
                {
                    send.Finish(error);
                }

                if (id == last)
                {
                    return;
                }
            }
        }
    }

    public void Fail(Exception exception)
    {
        lock (output.Lock)
        {
            _failure ??= exception;
            foreach (var send in _waiting.Concat(_unsettled.Values))
            {
                send.Finish(exception);
            }

            _waiting.Clear();
            _unsettled.Clear();
        }
    }

    private static uint Subtract(uint limit, uint used) => limit > used ? limit - used : 0;

    private void Attach(string address)
    {
        Span<byte> source = stackalloc byte[RawConnection.TerminusOverhead];
        var sourceWriter = new AmqpWriter(source);
        new AmqpSource().WriteTo(ref sourceWriter);

        var addressBytes = System.Text.Encoding.UTF8.GetBytes(address);
        Span<byte> target = new byte[RawConnection.TerminusOverhead + addressBytes.Length];
        var targetWriter = new AmqpWriter(target);
        new AmqpTarget { Address = addressBytes.AsSpan() }.WriteTo(ref targetWriter);

        output.Append(new AmqpAttach
        {
            Name = System.Text.Encoding.UTF8.GetBytes(LinkName),
            Handle = handle,
            SenderSettleMode = AmqpSenderSettleMode.Unsettled,
            Source = source[..(int)sourceWriter.BytesWritten],
            Target = target[..(int)targetWriter.BytesWritten],
            InitialDeliveryCount = 0,
        });
        _address = address;
    }

    private void SendWaiting()
    {
        while (_credit > 0 && _waiting.TryPeek(out var send))
        {
            // Every data section starts with at most 8 bytes before the body.
            var frames = (uint)((8 + send.Body.Length + _maxPayload - 1) / _maxPayload);
            if (frames > session.OutgoingWindow)
            {
                return;
            }

            _waiting.Dequeue();
            _credit--;
            session.OutgoingWindow -= frames;
            _unsettled.Add(_nextDeliveryId, send);
            Transfer(_nextDeliveryId++, send.Body.Span);
        }
    }

    /// <summary>Sends one data section (part 3, section 3.2.6), in as many frames as it needs.</summary>
    private void Transfer(uint id, ReadOnlySpan<byte> body)
    {
        Span<byte> header = stackalloc byte[8];
        ReadOnlySpan<byte> section = header[..WriteDataHeader(header, body.Length)];
        Span<byte> tag = stackalloc byte[sizeof(uint)];
        BinaryPrimitives.WriteUInt32BigEndian(tag, id);

        var isFirst = true;
        bool more;
        do
        {
            var part = body[..Math.Min(body.Length, _maxPayload - section.Length)];
            more = part.Length < body.Length;
            output.Append(
                new AmqpTransfer
                {
                    Handle = handle,
                    DeliveryId = isFirst ? id : null,
                    DeliveryTag = isFirst ? new AmqpOptionalBytes(tag) : default,
                    MessageFormat = isFirst ? 0u : null,
                    Settled = false,
                    More = more,
                },
                section,
                part);
            session.NextOutgoingId = unchecked(session.NextOutgoingId + 1);
            body = body[part.Length..];
            section = default;
            isFirst = false;
        }
        while (more);
    }

    private static int WriteDataHeader(Span<byte> destination, int length)
    {
        ReadOnlySpan<byte> descriptor = [0x00, 0x53, (byte)AmqpDescriptor.Data];
        descriptor.CopyTo(destination);
        if (length <= byte.MaxValue)
        {
            destination[3] = 0xa0;
            destination[4] = (byte)length;
            return 5;
        }

        destination[3] = 0xb0;
        BinaryPrimitives.WriteInt32BigEndian(destination[4..], length);
        return 8;
    }

    private sealed class PendingSend(ReadOnlyMemory<byte> body) : TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)
    {
        public ReadOnlyMemory<byte> Body { get; } = body;

        public void Finish(Exception? error)
        {
            if (error is null)
            {
                TrySetResult();
            }
            else
            {
                TrySetException(error);

                // Marks the error as observed, because the caller can have been cancelled.
                _ = Task.Exception;
            }
        }
    }
}

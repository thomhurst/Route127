using System.Buffers;
using System.Buffers.Binary;
using System.Text;
using Route127.Memory;
using Route127.Amqp.Server;

namespace Route127.Azure.Protocol.RequestResponse;

/// <summary>An encoded response.</summary>
/// <param name="Bytes">The whole message, or its start when it has a <paramref name="Rest"/>.</param>
/// <param name="DeliveredMessages">How many messages it delivers to the client.</param>
/// <param name="Rest">What follows when it carries a large message, whose chunks are not copied. Otherwise null.</param>
/// <param name="RestLength">The number of bytes in <paramref name="Rest"/>.</param>
internal readonly record struct EncodedResponse(
    ReadOnlyMemory<byte> Bytes, int DeliveredMessages, ReadOnlySequenceSegment<byte>? Rest = null, int RestLength = 0)
{
    /// <summary>The number of bytes in the whole message.</summary>
    public int Length => Bytes.Length + RestLength;
}

/// <summary>Sends the responses of a node to one client link, and keeps them while the link has no credit.</summary>
internal sealed class ResponseLink : IOutgoingLink
{
    /// <summary>The number of requests that can wait for their response, or for credit to send it.</summary>
    public const int MaxPending = 1000;

    /// <summary>
    /// The encoded bytes of waiting responses from which on no more requests are accepted, unless a small budget makes
    /// <see cref="ConnectionResponses.MaxWaitingBytesOfLink"/> lower. Twice the largest reply of a management operation.
    /// </summary>
    /// <remarks>
    /// The size of a response is not known when its request arrives, and a response is never dropped after its operation has
    /// run. The most that can wait is therefore less than this limit plus the responses of all operations that were running when
    /// it was reached. The read loop starts operations one at a time, so that is one response while every operation completes
    /// before its handler returns, as all of them do today. Operations that complete later can add one response each, and
    /// <see cref="MaxPending"/> limits their number. Give such an operation a small reply, or a limit of its own.
    /// </remarks>
    public const int MaxWaitingBytes = 32 * 1024 * 1024;

    /// <summary>A queue up to this size is kept when it is empty.</summary>
    public const int KeptCapacity = 16;

    private readonly RequestResponseNode _node;
    private readonly LinkGroup _group;
    private readonly IAmqpLink _link;
    private readonly ConnectionResponses _connection;
    private readonly bool _sendsSettled;
    private readonly CancellationTokenSource _ended = new();

    // Held while calling the link, so that responses keep their order. The outbox lock inside the link is always the last.
    private readonly Lock _lock = new();
    private readonly Queue<EncodedResponse> _responses = new();
    private int _pending;
    private long _waitingBytes;
    private ulong _lastTag;
    private bool _hasEnded;

    public ResponseLink(RequestResponseNode node, LinkGroup group, AttachContext context, ConnectionResponses connection)
    {
        _node = node;
        _group = group;
        _link = context.Link;
        _connection = connection;
        _sendsSettled = context.SenderSettleMode == SenderSettleMode.Settled;
        MaxMessageSize = (long)Math.Min(context.MaxMessageSize ?? long.MaxValue, long.MaxValue);
        Name = Encoding.UTF8.GetBytes(context.Name);
        PeerAddress = context.PeerAddress is { } address ? Encoding.UTF8.GetBytes(address) : null;
    }

    /// <summary>The name of the link in UTF-8.</summary>
    public byte[] Name { get; }

    /// <summary>The address of the client's end in UTF-8, or null.</summary>
    public byte[]? PeerAddress { get; }

    /// <summary>The largest message in bytes that the client accepts, or <see cref="long.MaxValue"/> when it set no limit.</summary>
    public long MaxMessageSize { get; }

    /// <summary>The number of waiting responses for which there is memory. For tests.</summary>
    internal int WaitingCapacity => _responses.Capacity;

    /// <summary>Cancelled when the link ends.</summary>
    public CancellationToken Ended => _ended.Token;

    /// <summary>
    /// Makes room for one response. Follow it with exactly one call to <see cref="Send"/> or <see cref="Release"/>.
    /// </summary>
    /// <returns>False when too many responses are pending, or too many bytes wait on the link or on the whole connection.</returns>
    public bool TryReserve()
    {
        lock (_lock)
        {
            if (_pending == MaxPending || _waitingBytes >= _connection.MaxWaitingBytesOfLink || _connection.IsFull)
            {
                return false;
            }

            _pending++;
            return true;
        }
    }

    /// <summary>Gives back the room of a response that will not be sent.</summary>
    public void Release()
    {
        lock (_lock)
        {
            _pending--;
        }
    }

    /// <summary>
    /// Sends an encoded message now, or when the client gives credit. Can be called on any thread. Uses the reservation, also
    /// when it throws.
    /// </summary>
    public void Send(EncodedResponse response)
    {
        lock (_lock)
        {
            if (_hasEnded)
            {
                return;
            }

            // The usual case is that nothing waits, so only the outbox counts the response.
            Flush();
            if (_responses.Count == 0 && TrySend(response))
            {
                return;
            }

            try
            {
                AllocationFaults.BeforeAllocation();
                _responses.Enqueue(response);
            }
            catch (OutOfMemoryException)
            {
                // Nobody will send it, so nothing else would end its reservation.
                _pending--;
                throw;
            }

            _waitingBytes += response.Length;
            _connection.Add(response);
        }
    }

    /// <inheritdoc/>
    public void OnFlow(uint credit, bool drain)
    {
        lock (_lock)
        {
            Flush();
            if (drain)
            {
                // Responses that did not fit into the outbox stay queued until the client gives credit again. Waiting for
                // room could leave the drain without an answer, because TrySend does not tell why it returned false.
                _link.CompleteDrain();
            }
        }
    }

    /// <inheritdoc/>
    public void OnDisposition(uint deliveryId, ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome) =>
        _link.Settle(deliveryId, new DeliveryOutcome { Kind = outcome.Kind, UndeliverableHere = outcome.UndeliverableHere });

    /// <inheritdoc/>
    public void OnWritable()
    {
        lock (_lock)
        {
            Flush();
        }
    }

    /// <inheritdoc/>
    public void OnDetached()
    {
        _node.Leave(_group, this);
        lock (_lock)
        {
            _hasEnded = true;
            while (_responses.TryDequeue(out var response))
            {
                _connection.Release(response);
            }

            _waitingBytes = 0;
        }

        // The callbacks belong to the handlers, so they must not run on the read loop.
        _ = _ended.CancelAsync();
    }

    private void Flush()
    {
        while (_responses.TryPeek(out var response) && TrySend(response))
        {
            _responses.Dequeue();
            _waitingBytes -= response.Length;
            _connection.Release(response);
        }

        // A client could otherwise fill the queue of one link after the other. Responses that do not wait never get here with a
        // large queue.
        if (_responses.Capacity > KeptCapacity && _responses.Count < _responses.Capacity / 4)
        {
            try
            {
                AllocationFaults.BeforeAllocation();
                _responses.TrimExcess(Math.Max(2 * _responses.Count, KeptCapacity));
            }
            catch (OutOfMemoryException)
            {
                // The caller has more to do. The next response tries again.
            }
        }
    }

    /// <summary>Passes a response to the link, which ends its reservation. Returns false when the link cannot take it now.</summary>
    private bool TrySend(in EncodedResponse response)
    {
        Span<byte> tag = stackalloc byte[sizeof(ulong)];
        BinaryPrimitives.WriteUInt64BigEndian(tag, _lastTag + 1);
        if (!_link.TrySend(new LinkTransfer
            {
                DeliveryTag = tag,
                Settled = _sendsSettled,
                CountsWhileQueued = true,
                Payload = response.Bytes,
                Rest = response.Rest,
                RestLength = response.RestLength,
                MessageCount = response.DeliveredMessages,
            }))
        {
            return false;
        }

        _lastTag++;
        _pending--;
        return true;
    }
}

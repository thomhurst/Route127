using System.Buffers.Binary;
using System.Text;
using Route127.Amqp.Server;

namespace Route127.Azure.Protocol.RequestResponse;

/// <summary>Sends the responses of a node to one client link, and keeps them while the link has no credit.</summary>
internal sealed class ResponseLink : IOutgoingLink
{
    /// <summary>The number of requests that can wait for their response, or for credit to send it.</summary>
    public const int MaxPending = 1000;

    private readonly RequestResponseNode _node;
    private readonly LinkGroup _group;
    private readonly IAmqpLink _link;
    private readonly bool _sendsSettled;
    private readonly CancellationTokenSource _ended = new();

    // Held while calling the link, so that responses keep their order. The outbox lock inside the link is always the last.
    private readonly Lock _lock = new();
    private readonly Queue<ReadOnlyMemory<byte>> _responses = new();
    private int _pending;
    private ulong _lastTag;
    private bool _hasEnded;

    public ResponseLink(RequestResponseNode node, LinkGroup group, AttachContext context)
    {
        _node = node;
        _group = group;
        _link = context.Link;
        _sendsSettled = context.SenderSettleMode == SenderSettleMode.Settled;
        Name = Encoding.UTF8.GetBytes(context.Name);
        PeerAddress = context.PeerAddress is { } address ? Encoding.UTF8.GetBytes(address) : null;
    }

    /// <summary>The name of the link in UTF-8.</summary>
    public byte[] Name { get; }

    /// <summary>The address of the client's end in UTF-8, or null.</summary>
    public byte[]? PeerAddress { get; }

    /// <summary>Cancelled when the link ends.</summary>
    public CancellationToken Ended => _ended.Token;

    /// <summary>
    /// Makes room for one response. Follow it with exactly one call to <see cref="Send"/> or <see cref="Release"/>.
    /// </summary>
    /// <returns>False when too many responses are pending.</returns>
    public bool TryReserve()
    {
        lock (_lock)
        {
            if (_pending == MaxPending)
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
    public void Send(ReadOnlyMemory<byte> response)
    {
        lock (_lock)
        {
            if (!_hasEnded)
            {
                _responses.Enqueue(response);
                Flush();
            }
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
            _responses.Clear();
        }

        // The callbacks belong to the handlers, so they must not run on the read loop.
        _ = _ended.CancelAsync();
    }

    private void Flush()
    {
        Span<byte> tag = stackalloc byte[sizeof(ulong)];
        while (_responses.TryPeek(out var response))
        {
            BinaryPrimitives.WriteUInt64BigEndian(tag, _lastTag + 1);
            if (!_link.TrySend(new LinkTransfer { DeliveryTag = tag, Settled = _sendsSettled, Payload = response }))
            {
                return;
            }

            _lastTag++;
            _responses.Dequeue();
            _pending--;
        }
    }
}

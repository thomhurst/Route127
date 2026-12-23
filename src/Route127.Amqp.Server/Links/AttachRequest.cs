using System.Buffers;
using System.Text;

namespace Route127.Amqp.Server.Links;

/// <summary>What a client asked for in an attach frame, and the answers that repeat it. Keeps its own copy of everything.</summary>
internal sealed class AttachRequest
{
    private readonly byte[] _name;
    private readonly byte[] _source;
    private readonly byte[] _target;
    private readonly byte[] _filter;
    private readonly byte[] _properties;
    private readonly string? _sourceAddress;
    private readonly string? _targetAddress;
    private readonly bool _isCoordinator;
    private readonly AmqpSenderSettleMode _senderSettleMode;
    private readonly AmqpReceiverSettleMode _receiverSettleMode;
    private readonly ulong? _maxMessageSize;

    public AttachRequest(in AmqpAttach attach)
    {
        _name = attach.Name.ToArray();
        _senderSettleMode = attach.SenderSettleMode;
        _receiverSettleMode = attach.ReceiverSettleMode;

        // Zero means no limit, like an absent value (part 2, section 2.7.3).
        _maxMessageSize = attach.MaxMessageSize is 0 ? null : attach.MaxMessageSize;
        _properties = attach.Properties.ToArray();
        Name = Encoding.UTF8.GetString(_name);
        Direction = attach.IsReceiver ? LinkDirection.Outgoing : LinkDirection.Incoming;
        InitialDeliveryCount = attach.InitialDeliveryCount ?? 0;

        _filter = [];
        _source = AmqpSource.EncodedNulls.ToArray();
        if (!attach.Source.IsEmpty)
        {
            var source = AmqpSource.Decode(attach.Source);
            _sourceAddress = ToText(source.Address);
            _filter = source.Filter.ToArray();
            if (HasFields(attach.Source))
            {
                _source = attach.Source.ToArray();
            }
        }

        _target = AmqpTarget.EncodedNulls.ToArray();
        if (!attach.Target.IsEmpty)
        {
            if (AmqpDescriptor.Peek(attach.Target).Code == AmqpDescriptor.Coordinator)
            {
                AmqpCoordinator.Decode(attach.Target);
                _isCoordinator = true;
                _target = EncodedNullCoordinator.ToArray();
            }
            else
            {
                _targetAddress = ToText(AmqpTarget.Decode(attach.Target).Address);
            }

            if (HasFields(attach.Target))
            {
                _target = attach.Target.ToArray();
            }
        }
    }

    public string Name { get; }

    public LinkDirection Direction { get; }

    /// <summary>The address of the node that the client uses. Null for a transaction coordinator.</summary>
    public string? Address => IsOutgoing ? _sourceAddress : _targetAddress;

    /// <summary>The client's delivery count when it is the sender.</summary>
    public uint InitialDeliveryCount { get; }

    /// <summary>Whether every delivery to the client has to be settled.</summary>
    public bool SendsSettled => _senderSettleMode == AmqpSenderSettleMode.Settled;

    private bool IsOutgoing => Direction == LinkDirection.Outgoing;

    // A coordinator in which the only field is null.
    private static ReadOnlySpan<byte> EncodedNullCoordinator => [0x00, 0x53, 0x30, 0xc0, 0x02, 0x01, 0x40];

    public AttachContext CreateContext(AmqpSession session, IAmqpLink link) => new()
    {
        Connection = session.Connection,
        SessionKey = session,
        Link = link,
        HostName = session.HostName,
        Name = Name,
        Direction = Direction,
        Address = Address,
        PeerAddress = IsOutgoing ? _targetAddress : _sourceAddress,
        IsCoordinator = _isCoordinator && !IsOutgoing,
        SenderSettleMode = (SenderSettleMode)_senderSettleMode,
        ReceiverSettleMode = (ReceiverSettleMode)_receiverSettleMode,
        MaxMessageSize = _maxMessageSize,
        EncodedFilter = _filter,
        EncodedProperties = _properties,
    };

    /// <summary>Accepts the link. Returns false when the frame is larger than the client accepts.</summary>
    public bool TrySendReply(AmqpSession session, uint handle, LinkAttachResult result) => session.TrySend(new AmqpAttach
    {
        Name = _name,
        Handle = handle,
        IsReceiver = !IsOutgoing,
        SenderSettleMode = _senderSettleMode,
        ReceiverSettleMode = _receiverSettleMode,
        Source = GetSource(result.EncodedFilter.Span),
        Target = _target,
        InitialDeliveryCount = IsOutgoing ? 0 : null,
        MaxMessageSize = IsOutgoing ? null : result.MaxMessageSize,
        Properties = result.EncodedProperties.Span,
    });

    /// <summary>
    /// Refuses the link: the terminus on our side is null, which tells the client to wait for the detach that has to follow
    /// (part 2, section 2.6.3). Returns false when the frame is larger than the client accepts.
    /// </summary>
    /// <remarks>
    /// The other terminus is null too. Up to 1.4.0, go-amqp takes the link for accepted when only one is:
    /// https://github.com/Azure/go-amqp/blob/v1.4.0/link.go#L167-L178
    /// </remarks>
    public bool TrySendRefusal(AmqpSession session, uint handle) => session.TrySend(new AmqpAttach
    {
        Name = _name,
        Handle = handle,
        IsReceiver = !IsOutgoing,
        SenderSettleMode = _senderSettleMode,
        ReceiverSettleMode = _receiverSettleMode,
        InitialDeliveryCount = IsOutgoing ? 0 : null,
    });

    private static string? ToText(AmqpOptionalBytes text) => text.HasValue ? Encoding.UTF8.GetString(text.Value) : null;

    // The Python SDK detaches when a terminus is null or an empty list, so an empty one is answered with a list of nulls.
    private static bool HasFields(ReadOnlySpan<byte> terminus)
    {
        var reader = new AmqpReader(terminus);
        reader.ReadDescriptor();
        reader.ReadList(out var count);
        return count > 0;
    }

    private ReadOnlySpan<byte> GetSource(ReadOnlySpan<byte> filter)
    {
        if (filter.SequenceEqual(_filter))
        {
            return _source;
        }

        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        try
        {
            AmqpSource.WriteWithFilter(ref writer, _source, filter);
            writer.Flush();
        }
        finally
        {
            writer.Dispose();
        }

        return output.WrittenSpan;
    }
}

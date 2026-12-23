namespace Route127.Bench.Load.Raw;

/// <summary>
/// The state of the AMQP session that both links of a connection share (part 2, section 2.5.6). The outgoing side is only
/// for code that holds the lock of the output. The read loop alone changes the incoming side.
/// </summary>
internal sealed class RawSession(uint maxFrameSize, uint nextIncomingId, uint outgoingWindow)
{
    /// <summary>The window that this client announces. It is that of the SDK, and means that there is no limit.</summary>
    public const uint Window = uint.MaxValue;

    public const uint InitialOutgoingId = 0;

    /// <summary>The largest frame that the server accepts.</summary>
    public uint MaxFrameSize { get; } = maxFrameSize;

    public uint NextOutgoingId { get; set; } = InitialOutgoingId;

    /// <summary>The number of transfer frames that the server accepts now.</summary>
    public uint OutgoingWindow { get; set; } = outgoingWindow;

    public uint NextIncomingId { get; set; } = nextIncomingId;
}

namespace Route127.Amqp;

/// <summary>The settlement policy of a sender (part 2, section 2.8.2).</summary>
public enum AmqpSenderSettleMode : byte
{
    /// <summary>Every delivery is sent unsettled.</summary>
    Unsettled = 0,

    /// <summary>Every delivery is sent settled.</summary>
    Settled = 1,

    /// <summary>Each delivery says whether it is settled. The default.</summary>
    Mixed = 2,
}

/// <summary>The settlement policy of a receiver (part 2, section 2.8.3).</summary>
public enum AmqpReceiverSettleMode : byte
{
    /// <summary>The receiver settles without waiting for the sender. The default.</summary>
    First = 0,

    /// <summary>The receiver settles after the sender has settled.</summary>
    Second = 1,
}

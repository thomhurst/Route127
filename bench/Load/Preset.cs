namespace Route127.Bench.Load;

/// <summary>The side of the server that a preset measures. The other side only keeps it busy.</summary>
internal enum MeasuredSide
{
    /// <summary>From the call to send until the server accepts the message.</summary>
    Send,

    /// <summary>Until the client has received the message and, with peek-lock, the server has settled it.</summary>
    Receive,
}

internal enum ReceiveStyle
{
    ReceiveAndDelete,
    PeekLock,
    Processor,
    SessionProcessor,
}

/// <summary>A named scenario.</summary>
/// <param name="MaxBatch">The most messages in one send operation. Large messages make it smaller.</param>
/// <param name="Subscriptions">Zero for a queue. Otherwise every message must arrive at this many subscriptions.</param>
internal sealed record Preset(
    string Name,
    MeasuredSide Measured,
    ReceiveStyle Receive,
    string DefaultEntity,
    int MaxBatch = 1,
    int Subscriptions = 0)
{
    /// <summary>Leaves room for headers under the 256 KB limit of the Standard tier.</summary>
    private const int MaxBatchBytes = 200 * 1_024;

    public static readonly IReadOnlyList<Preset> All =
    [
        new("send-single", MeasuredSide.Send, ReceiveStyle.ReceiveAndDelete, "bench-queue"),
        new("send-batch", MeasuredSide.Send, ReceiveStyle.ReceiveAndDelete, "bench-queue", MaxBatch: 100),
        new("receive-and-delete", MeasuredSide.Receive, ReceiveStyle.ReceiveAndDelete, "bench-queue"),
        new("peek-lock-complete", MeasuredSide.Receive, ReceiveStyle.PeekLock, "bench-queue"),
        new("processor", MeasuredSide.Receive, ReceiveStyle.Processor, "bench-queue"),
        new("sessions", MeasuredSide.Receive, ReceiveStyle.SessionProcessor, "bench-session-queue"),
        new("fan-out-10", MeasuredSide.Receive, ReceiveStyle.PeekLock, "bench-topic", Subscriptions: 10),
    ];

    /// <summary>How many places each message must arrive at.</summary>
    public int Destinations => Math.Max(1, Subscriptions);

    public int BatchSizeFor(int messageBytes) => Math.Clamp(MaxBatchBytes / messageBytes, 1, MaxBatch);

    public static string SubscriptionName(int index) => $"sub-{index}";
}

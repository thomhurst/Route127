using System.Globalization;

namespace Route127.Bench.Load.Mixed;

/// <summary>The part of the mix that a message belongs to.</summary>
internal enum SoakStream
{
    Queue,
    Topic,
    Sessions,

    /// <summary>A queue with short locks, whose messages are left until their lock expires.</summary>
    Locks,
}

/// <summary>What the receivers do with a message.</summary>
internal enum SoakFate
{
    Complete,

    /// <summary>Abandon the first delivery and complete the second.</summary>
    Abandon,

    /// <summary>Move it to the dead-letter queue, and complete it there.</summary>
    DeadLetter,

    /// <summary>Let the lock of the first delivery expire, and complete the second.</summary>
    ExpireOnce,

    /// <summary>Let every lock expire, until the server moves it to the dead-letter queue. Complete it there.</summary>
    ExpireAlways,
}

/// <summary>Decides from the number of a message where it goes and what happens to it, so nothing has to be remembered.</summary>
internal static class SoakPlan
{
    /// <summary>Messages are sent in blocks of this many, and every block has the same mix.</summary>
    public const int BlockSize = 100;

    /// <summary>These match <c>bench/Soak.json</c>.</summary>
    public const string Queue = "soak-queue";
    public const string Topic = "soak-topic";
    public const string SessionQueue = "soak-session-queue";
    public const string LockQueue = "soak-lock-queue";
    public const int Subscriptions = 3;
    public const int LockQueueMaxDeliveries = 2;
    public const int MaxDeliveries = 10;
    public static readonly TimeSpan LockQueueLock = TimeSpan.FromSeconds(5);
    public static readonly TimeSpan Lock = TimeSpan.FromSeconds(30);

    private const int TopicFrom = 50;
    private const int SessionsFrom = 70;
    private const int LocksFrom = 99;

    /// <summary>
    /// Each session gets this many messages and is never used again, so that a server that keeps something for each session
    /// grows.
    /// </summary>
    private const int MessagesPerSession = 100;
    private const int SessionsAtOnce = 16;

    public static SoakStream StreamOf(long sequence) => (sequence % BlockSize) switch
    {
        < TopicFrom => SoakStream.Queue,
        < SessionsFrom => SoakStream.Topic,
        < LocksFrom => SoakStream.Sessions,
        _ => SoakStream.Locks,
    };

    public static SoakFate FateOf(long sequence) => (sequence % BlockSize) switch
    {
        0 => SoakFate.DeadLetter,
        1 => SoakFate.Abandon,
        LocksFrom => sequence / BlockSize % 2 == 0 ? SoakFate.ExpireOnce : SoakFate.ExpireAlways,
        _ => SoakFate.Complete,
    };

    public static string EntityOf(SoakStream stream) => stream switch
    {
        SoakStream.Queue => Queue,
        SoakStream.Topic => Topic,
        SoakStream.Sessions => SessionQueue,
        _ => LockQueue,
    };

    /// <summary>How many places a message must arrive at.</summary>
    public static int DestinationsOf(SoakStream stream) => stream == SoakStream.Topic ? Subscriptions : 1;

    /// <summary>How many places the messages of one block must arrive at together.</summary>
    public static int DestinationsOfBlock { get; } = Enumerable.Range(0, BlockSize).Sum(index => DestinationsOf(StreamOf(index)));

    public static TimeSpan LockOf(SoakStream stream) => stream == SoakStream.Locks ? LockQueueLock : Lock;

    public static int MaxDeliveriesOf(SoakStream stream) => stream == SoakStream.Locks ? LockQueueMaxDeliveries : MaxDeliveries;

    public static string? SessionOf(long sequence)
    {
        if (StreamOf(sequence) != SoakStream.Sessions)
        {
            return null;
        }

        var index = (sequence / BlockSize * (LocksFrom - SessionsFrom)) + (sequence % BlockSize) - SessionsFrom;
        return string.Create(CultureInfo.InvariantCulture, $"session-{index / (SessionsAtOnce * MessagesPerSession)}-{index % SessionsAtOnce}");
    }
}

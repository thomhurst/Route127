namespace Route127.Azure.Broker;

/// <summary>
/// The bytes that storing something costs besides its content, for the <see cref="MemoryBudget"/>. Measured on 64-bit .NET 11:
/// <c>MemoryChargeTests</c> compares them with the real growth of the heap.
/// </summary>
internal static class MemoryOverhead
{
    /// <summary>One message in one entity.</summary>
    /// <remarks>
    /// Its slot in the store needs about 35 bytes, and its lock another 110 while a receiver holds it. This is between the two,
    /// because counting each lock would cost every delivery two more interlocked operations. The entry of a scheduled message in
    /// its <see cref="ScheduleTracker"/>, or of one that expires in its <see cref="ExpiryTracker"/> and in the store, also fits in it,
    /// and so does the source of a forwarded dead letter.
    /// </remarks>
    public const int Record = 80;

    /// <summary>One encoded message: its object and the header of its array.</summary>
    public const int Message = 112;

    /// <summary>One <see cref="TopicPayload"/> with its encoded message.</summary>
    public const int Payload = Message + 40;

    /// <summary>One string, without its characters.</summary>
    private const int String = 24;

    /// <summary>What a session knows about one of its messages.</summary>
    public const int SessionMessage = 176;

    /// <summary>One session with its lock, without its id.</summary>
    private const int Session = 320;

    /// <summary>One operation of a transaction that sets the state of a session, with its place in the list of operations.</summary>
    private const int StateOperation = 72;

    /// <summary>One operation of a transaction that cancels scheduled messages, with its place in the list of operations.</summary>
    private const int CancelOperation = 48;

    /// <summary>The number of a message that a transaction cancels: in the array of its operation, and in the set of the transaction.</summary>
    private const int CancelledNumber = 40;

    /// <summary>The header of an array.</summary>
    private const int Array = 24;

    /// <summary>
    /// Returns the overhead of a session state that waits for the commit of a transaction. Clearing a state also has it, because
    /// nothing else limits how often one transaction does that.
    /// </summary>
    public static int GetPendingState(byte[]? state) => StateOperation + (state is { Length: > 0 } ? Array : 0);

    /// <summary>Returns the overhead of cancelling scheduled messages at the commit of a transaction.</summary>
    /// <param name="count">The number of different messages.</param>
    public static long GetPendingCancel(int count) => CancelOperation + Array + ((long)CancelledNumber * count);

    /// <summary>Returns the overhead of one session.</summary>
    public static int GetSession(string id) => Session + (sizeof(char) * id.Length);

    /// <summary>Returns the overhead of a scheduled message in a <see cref="TopicSchedule"/>, which also holds its session id.</summary>
    public static int GetHeldMessage(string? sessionId) => Record + Message + GetText(sessionId);

    /// <summary>Returns the overhead of a message in a <see cref="TransferList"/>, which also holds what the sender asked for.</summary>
    public static int GetTransfer(in SendOptions options) =>
        GetHeldMessage(options.SessionId) + GetText(options.MessageId) + GetText(options.PartitionKey);

    /// <summary>
    /// Returns the overhead of a new message in an entity that requires sessions. The session is included, because only the
    /// entity lock tells whether it exists: <see cref="SessionTable.Add"/> then gives its part back.
    /// </summary>
    public static int GetSessionMessage(string sessionId) => SessionMessage + GetSession(sessionId);

    private static int GetText(string? text) => text is null ? 0 : String + (sizeof(char) * text.Length);
}

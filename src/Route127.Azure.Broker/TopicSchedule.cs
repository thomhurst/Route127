using System.Runtime.InteropServices;

namespace Route127.Azure.Broker;

/// <summary>
/// The scheduled messages that a topic holds until their time. Not thread-safe: every member is called under the lock of the
/// topic, except <see cref="UpdateTimer"/>.
/// </summary>
/// <remarks>
/// A topic has no <see cref="MessageStore"/>, because nobody receives or peeks its messages. Between two scheduled messages it
/// can number many that it does not hold, so they are in a dictionary, whose memory does not depend on the gaps.
/// </remarks>
internal sealed class TopicSchedule
{
    // How many messages become active before other threads get a turn.
    private const int GroupSize = 256;

    // Memory for this many messages is never given back, so that a small topic does not allocate it again and again.
    private const int KeptMessages = 256;

    private readonly EntitySize _size;
    private readonly Dictionary<long, HeldMessage> _messages = [];
    private readonly ScheduleTracker _times;
    private long _bytes;
    private long _overhead;

    /// <summary>Creates a schedule without messages.</summary>
    /// <param name="clock">The broker clock.</param>
    /// <param name="size">Counts the messages. Whoever adds one has reserved its size.</param>
    /// <param name="onDue">Called without a lock when a message may be due. It takes messages until there are none.</param>
    /// <param name="retries">Tries again when there is no memory for the timer. Null is only for tests.</param>
    public TopicSchedule(TimeProvider clock, EntitySize size, Action onDue, TimerRetries? retries = null)
    {
        _size = size;
        _times = new ScheduleTracker(clock, onDue, _messages.ContainsKey, RemoveCancelled, retries);
    }

    /// <summary>The number of messages. Can be read without the lock, unlike that of the dictionary.</summary>
    public int Count { get; private set; }

    /// <summary>The number of messages and times that fit without new memory, for tests.</summary>
    internal (int Messages, int Times) Capacity => (_messages.Capacity, _times.Capacity);

    /// <summary>Returns the overhead of holding a message, which is reserved with its bytes.</summary>
    public static int GetOverhead(string? sessionId) => MemoryOverhead.GetHeldMessage(sessionId);

    /// <summary>Holds a message until its scheduled time. Changes nothing when there is no memory for it.</summary>
    /// <param name="number">Its number in the topic.</param>
    /// <param name="item">The message.</param>
    /// <param name="hopCount">See <see cref="ForwardedValues.HopCount"/>.</param>
    /// <param name="areChunksReserved">See <see cref="MessageChunks.Hold"/>. Nothing for a message without chunks.</param>
    public void Add(long number, in EnqueueItem item, byte hopCount, bool areChunksReserved = true)
    {
        Room.Ensure(_messages, _messages.Count + 1);
        _times.Reserve();
        _messages.Add(number, new HeldMessage(item.Message, item.Options.SessionId, item.Options.TimeToLive, hopCount));
        Count++;
        _bytes += item.Message.Length;
        _overhead += GetOverhead(item.Options.SessionId) + item.Message.GetChunkOverhead(withChunks: false);
        item.Message.HoldChunks(_size.Memory, isReserved: areChunksReserved);
        _times.Add(number, item.Options.ScheduledEnqueueTime.GetValueOrDefault().UtcTicks);
    }

    /// <summary>Whether a message is here.</summary>
    public bool Contains(long number) => _messages.ContainsKey(number);

    /// <summary>Removes all of these messages, or none when one of them is not here.</summary>
    public BrokerError Cancel(ReadOnlySpan<long> numbers)
    {
        var (bytes, overhead) = (_bytes, _overhead);
        var error = _times.Cancel(numbers);
        _size.Release(bytes - _bytes, overhead - _overhead);
        LimitMemory();

        return error;
    }

    /// <summary>
    /// Moves a group of due messages to an empty list, in the order in which they become active. They stay counted, and the
    /// caller takes that over, also the hold on the chunks of large ones. When it finds none, it sets the timer for the next message.
    /// </summary>
    /// <returns>Whether it found any.</returns>
    public bool TakeDue(long now, DueMessages due)
    {
        var (bytes, overhead) = (_bytes, _overhead);
        while (due.Count < GroupSize && _times.TryGetDue(now, out var number, out var scheduledTicks))
        {
            try
            {
                due.Reserve();
            }
            catch (OutOfMemoryException) when (due.Count > 0)
            {
                // Those that were taken come first.
                break;
            }

            _times.Take();
            due.Add(Remove(number), ScheduleTracker.GetEnqueuedTicks(scheduledTicks));
        }

        due.Bytes = bytes - _bytes;
        due.Overhead = overhead - _overhead;
        LimitMemory();
        if (due.Count == 0)
        {
            _times.RestartTimer();
        }

        return due.Count > 0;
    }

    /// <summary>Lets go of every message and turns the timer off, because the topic is deleted.</summary>
    public void Clear()
    {
        foreach (var message in _messages.Values)
        {
            message.Message.ReleaseChunks(_size.Memory);
        }

        _messages.Clear();
        Room.Trim(_messages, 0);
        _times.Clear();
        _size.Release(_bytes, _overhead);
        _bytes = _overhead = 0;
        Count = 0;
    }

    /// <inheritdoc cref="ScheduleTracker.RestartTimer"/>
    public void RestartTimer() => _times.RestartTimer();

    /// <inheritdoc cref="ScheduleTracker.UpdateTimer"/>
    public void UpdateTimer() => _times.UpdateTimer();

    private void RemoveCancelled(long number) => Remove(number).Message.ReleaseChunks(_size.Memory);

    private HeldMessage Remove(long number)
    {
        _messages.Remove(number, out var message);
        Count--;
        _bytes -= message.Message.Length;
        _overhead -= GetOverhead(message.SessionId) + message.Message.GetChunkOverhead(withChunks: false);

        return message;
    }

    /// <summary>Gives memory back after a peak. The messages that left since the last time pay for the copy.</summary>
    private void LimitMemory()
    {
        if (_messages.Capacity > 4 * Math.Max(_messages.Count, KeptMessages))
        {
            Room.Trim(_messages, Math.Max(_messages.Count, KeptMessages));
        }
    }
}

/// <summary>A message that waits in a topic.</summary>
/// <param name="Message">The message.</param>
/// <param name="SessionId">Its session id, or null.</param>
/// <param name="TimeToLive">Its own time-to-live, or null. It starts at the scheduled time.</param>
/// <param name="HopCount">
/// See <see cref="ForwardedValues.HopCount"/>. The other values are never set: only a message that was sent via another entity can
/// still be scheduled when it is forwarded, and its number comes from this topic.
/// </param>
internal readonly record struct HeldMessage(EncodedMessage Message, string? SessionId, TimeSpan? TimeToLive, byte HopCount);

/// <summary>What a scheduled message keeps when it becomes active.</summary>
/// <param name="EnqueuedTicks">Its enqueued time.</param>
/// <param name="HopCount">See <see cref="ForwardedValues.HopCount"/>.</param>
internal readonly record struct ActivatedValues(long EnqueuedTicks, byte HopCount);

/// <summary>Messages that a <see cref="TopicSchedule"/> gave up because their time has come. Used by one thread.</summary>
internal sealed class DueMessages
{
    private readonly List<EnqueueItem> _items = [];
    private readonly List<ActivatedValues> _values = [];

    public int Count => _items.Count;

    /// <summary>The messages, without their scheduled time.</summary>
    public ReadOnlySpan<EnqueueItem> Items => CollectionsMarshal.AsSpan(_items);

    /// <summary>What each message keeps.</summary>
    public ReadOnlySpan<ActivatedValues> Values => CollectionsMarshal.AsSpan(_values);

    /// <summary>The number of the first message in the topic. The others follow it.</summary>
    public long FirstNumber { get; set; }

    /// <summary>The encoded size that is still counted for the messages.</summary>
    public long Bytes { get; set; }

    /// <summary>The overhead that is still counted for them.</summary>
    public long Overhead { get; set; }

    /// <summary>Gets the memory for one more message, so that <see cref="Add"/> cannot fail.</summary>
    public void Reserve()
    {
        var items = _items;
        Room.Ensure(ref items);
        var values = _values;
        Room.Ensure(ref values);
    }

    public void Add(in HeldMessage message, long enqueuedTicks)
    {
        _items.Add(new EnqueueItem(message.Message, new SendOptions { SessionId = message.SessionId, TimeToLive = message.TimeToLive }));
        _values.Add(new ActivatedValues(enqueuedTicks, message.HopCount));
    }

    /// <summary>Lets go of the messages, so that the next group can use the list.</summary>
    public void Clear()
    {
        _items.Clear();
        _values.Clear();
    }
}

using System.Buffers.Binary;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using Route127.Memory;

namespace Route127.Azure.Broker;

/// <summary>
/// The sessions of one entity with their messages and locks. Holds the data and keeps it consistent; <see cref="SessionManager"/>
/// decides what happens. Not thread-safe: every member is called under the entity lock.
/// </summary>
/// <param name="size">Counts the sessions, their messages and their state.</param>
/// <remarks>
/// <see cref="Reserve"/> gets the memory for <see cref="Deliver"/> and <see cref="DeliverDeferred"/>. The members that end or remove
/// something need none. The others change nothing when there is no memory.
/// </remarks>
internal sealed class SessionTable(EntitySize size)
{
    // Memory for this many entries is never given back, so that common use does not allocate it again and again.
    private const int KeptEntries = 256;

    // Session ids that differ only in case are different sessions.
    private readonly Dictionary<string, Session> _sessions = new(StringComparer.Ordinal);
    private readonly Dictionary<long, SessionMessage> _messages = [];
    private readonly Dictionary<Guid, SessionMessage> _delivered = [];
    private readonly Dictionary<long, SessionLock> _locks = [];
    private LinkedItems<Session, Session.Available> _available;

    // A token is the number of the lock, and this value plus the number of the delivery. The random start makes tokens differ
    // between entities.
    private readonly long _tokenStart = BinaryPrimitives.ReadInt64LittleEndian(Guid.NewGuid().ToByteArray());
    private long _lastDelivery;
    private long _lastLock;

    // What the sessions count, without their messages.
    private long _stateSize;
    private long _sessionOverhead;

    /// <summary>The number of sessions in memory.</summary>
    public int Count => _sessions.Count;

    /// <summary>The number of locked sessions, with those whose lock is over but has not been ended.</summary>
    public int LockCount => _locks.Count;

    /// <summary>The number of entries that fit without new memory, for tests.</summary>
    internal int Capacity => _sessions.Capacity + _messages.Capacity + _delivered.Capacity + _locks.Capacity;

    /// <summary>The session that has been available longest, or null.</summary>
    public Session? FirstAvailable => _available.First;

    public IReadOnlyCollection<Session> Sessions => _sessions.Values;

    public Session? Find(string id) => _sessions.GetValueOrDefault(id);

    /// <summary>
    /// Finds a session, or creates it to lock it. A new one counts whatever the memory budget is, because a client must always be
    /// able to receive. The number of locks has a limit of its own.
    /// </summary>
    public Session GetOrAdd(string id)
    {
        if (TryAdd(id, out var session))
        {
            size.Add(0, MemoryOverhead.GetSession(id));
        }

        return session;
    }

    /// <summary>
    /// Adds a message that the store is about to add. Its number is the highest, unless a transaction scheduled it. It cannot be
    /// delivered before <see cref="MakeReady"/>. The caller has reserved <see cref="MemoryOverhead.GetSessionMessage"/>.
    /// </summary>
    public void Add(long number, string sessionId, bool isScheduled = false)
    {
        var isNew = TryAdd(sessionId, out var session);
        try
        {
            AddMessage(number, session, isScheduled);
        }
        catch (OutOfMemoryException) when (isNew)
        {
            // Nothing else would remove it. That stops counting it, and it still belongs to the caller.
            size.Add(0, MemoryOverhead.GetSession(sessionId));
            RemoveIfUnused(session);
            throw;
        }

        if (!isNew)
        {
            size.Release(0, MemoryOverhead.GetSession(sessionId));
        }
    }

    /// <summary>
    /// Replaces a scheduled message with one under a new number, which must be the highest. It cannot be delivered before
    /// <see cref="MakeReady"/>.
    /// </summary>
    public void Activate(long number, long newNumber)
    {
        // The new one first, so that the session is never without a message. Removing the old one returns what the new one counts.
        AddMessage(newNumber, _messages[number].Session, isScheduled: false);
        size.Add(0, MemoryOverhead.SessionMessage);
        Remove(number);
    }

    /// <summary>Puts a message in its place among those that can be delivered, and returns its session.</summary>
    public Session MakeReady(long number)
    {
        var message = _messages[number];
        LeaveGroup(message);
        Insert(ref message.Session.Ready, message, SessionMessageGroup.Ready);
        return message.Session;
    }

    /// <summary>
    /// Takes a message out of those that can be delivered. It then is in no group, and stays in the session until <see cref="Remove"/>.
    /// </summary>
    public void SetAside(long number)
    {
        var message = _messages[number];
        LeaveGroup(message);
        if (message.Session.Ready.First is null)
        {
            MakeUnavailable(message.Session);
        }
    }

    /// <summary>Gets the memory for more delivered messages, so that marking them cannot fail.</summary>
    public void Reserve(int deliveries) => Room.Ensure(_delivered, _delivered.Count + deliveries);

    /// <summary>Marks the first ready message of a locked session as delivered.</summary>
    /// <param name="sessionLock">The lock of the session.</param>
    /// <param name="token">A token from <see cref="CreateToken"/>.</param>
    public void Deliver(SessionLock sessionLock, Guid token)
    {
        Reserve(1);
        var message = sessionLock.Session!.Ready.First!;
        LeaveGroup(message);
        message.Token = token;
        _delivered.Add(token, message);
        Insert(ref sessionLock.Delivered, message, SessionMessageGroup.Delivered);
    }

    /// <summary>Marks a deferred message of a locked session as fetched.</summary>
    /// <param name="sessionLock">The lock of the session.</param>
    /// <param name="number">The number of the message, which is in no group.</param>
    /// <param name="token">A token from <see cref="CreateToken"/>.</param>
    public void DeliverDeferred(SessionLock sessionLock, long number, Guid token)
    {
        Reserve(1);
        var message = _messages[number];
        message.Token = token;
        message.Group = SessionMessageGroup.Fetched;
        _delivered.Add(token, message);
        sessionLock.Fetched.AddLast(message);
    }

    /// <summary>Returns the session of a message, or null when no session has it.</summary>
    public Session? FindSessionOf(long number) => _messages.GetValueOrDefault(number)?.Session;

    /// <summary>Ends the lock token of a message. The message then is in no group.</summary>
    public void EndDelivery(SessionMessage message)
    {
        message.IsPending = false;
        LeaveGroup(message);
    }

    /// <summary>
    /// Removes a message in any state. Does nothing for one that is not in the table, because it goes straight to the dead-letter
    /// subqueue: see <see cref="MessageEntity.AddCopies"/> and <see cref="DeadLettering.IsHeaderTooLarge"/>.
    /// </summary>
    public void Remove(long number)
    {
        if (!_messages.Remove(number, out var message))
        {
            return;
        }

        size.Release(0, MemoryOverhead.SessionMessage);
        LeaveGroup(message);
        var session = message.Session;
        session.Messages.Remove(message);
        session.MessageCount--;
        session.ScheduledCount -= message.IsScheduled ? 1 : 0;
        LimitMemory(_messages);
        RemoveIfUnused(session);
        if (session.Ready.First is null)
        {
            MakeUnavailable(session);
        }
    }

    /// <summary>Adds a session that is not locked and has a ready message to the end of the available ones.</summary>
    public void MakeAvailable(Session session)
    {
        if (!session.IsAvailable)
        {
            _available.AddLast(session);
        }
    }

    /// <summary>Locks a session that is not locked. Changes nothing when there is no memory for it.</summary>
    public SessionLock Lock(Session session, SessionManager manager, long endTicks)
    {
        Room.Ensure(_locks, _locks.Count + 1);
        AllocationFaults.BeforeAllocation();
        var added = new SessionLock(manager, session, _lastLock + 1, endTicks);
        _lastLock++;
        MakeUnavailable(session);
        session.Lock = added;
        _locks.Add(added.Id, added);

        return added;
    }

    /// <summary>Ends a lock whose delivered messages have been returned.</summary>
    public void Unlock(SessionLock ended)
    {
        var session = ended.Session!;
        ended.Session = null;
        ended.Consumer = null;
        session.Lock = null;
        _locks.Remove(ended.Id);
        LimitMemory(_locks);
        RemoveIfUnused(session);
    }

    public SessionLock? FindLock(long id) => _locks.GetValueOrDefault(id);

    /// <summary>Finds the message of a token that was issued and not used.</summary>
    public bool TryGetDelivered(Guid token, [NotNullWhen(true)] out SessionMessage? message) => _delivered.TryGetValue(token, out message);

    /// <summary>Creates a token for one delivery.</summary>
    public Guid CreateToken(SessionLock sessionLock) => Encode(sessionLock, unchecked(_tokenStart + ++_lastDelivery));

    /// <summary>The key of a lock in the <see cref="LockTracker"/>. Never equals the token of a delivery.</summary>
    public Guid GetTrackerKey(SessionLock sessionLock) => Encode(sessionLock, _tokenStart);

    /// <summary>
    /// Returns the lock under which a token was issued, while it is held, or null. The token itself tells, so that nothing has to be
    /// remembered about settled messages.
    /// </summary>
    public SessionLock? FindLockOf(Guid token)
    {
        Span<byte> bytes = stackalloc byte[16];
        token.TryWriteBytes(bytes);
        var delivery = unchecked((ulong)(BinaryPrimitives.ReadInt64LittleEndian(bytes[8..]) - _tokenStart));

        return delivery - 1 < (ulong)_lastDelivery ? FindLock(BinaryPrimitives.ReadInt64LittleEndian(bytes)) : null;
    }

    /// <summary>
    /// Finds the first message of a session whose number is not below a given one. A number that exists is found directly. Reading
    /// page after page does not start from the beginning each time, as long as the last message of the page before is still there.
    /// </summary>
    public SessionMessage? FindMessage(Session session, long fromNumber)
    {
        if (_messages.TryGetValue(fromNumber, out var exact) && ReferenceEquals(exact.Session, session))
        {
            return exact;
        }

        if (_messages.TryGetValue(fromNumber - 1, out var before) && ReferenceEquals(before.Session, session))
        {
            return before.Next;
        }

        var message = session.Messages.First;
        while (message is not null && message.Number < fromNumber)
        {
            message = message.Next;
        }

        return message;
    }

    /// <summary>
    /// Replaces the state of a session, or returns why the new one does not fit. A state that is not larger always fits. Called under
    /// the lock, and followed by <see cref="MemoryBudget.LogRefusal"/> when it fails.
    /// </summary>
    /// <param name="session">The session. It is locked, so it stays, also without state.</param>
    /// <param name="state">The new state, or null to clear it.</param>
    /// <param name="limit">The size limit of the entity.</param>
    /// <param name="now">The time in UTC ticks.</param>
    public BrokerError SetState(Session session, byte[]? state, long limit, long now)
    {
        var held = session.Lock!;
        var growth = GetLength(state) - GetLength(session.State);

        // While states wait for a commit, what this one does not use stays reserved for them.
        var room = held.PendingStates == 0 ? 0 : Math.Max(held.StateRoom - growth, 0);
        var bytes = growth + room - held.StateRoom;
        var error = size.TryReserve(bytes, growth - bytes, limit);
        if (!error.IsSuccess)
        {
            CountRefusal(error);

            return error;
        }

        SetRoom(held, room);
        Store(session, state, now);

        return default;
    }

    /// <summary>
    /// Reserves what a state needs until the commit of its transaction and after it, or returns why it does not fit. One that is not
    /// larger than the current one always fits in the entity. Called under the lock, and followed by
    /// <see cref="MemoryBudget.LogRefusal"/> when it fails.
    /// </summary>
    /// <remarks>
    /// States of one session replace each other, so room for the largest one is enough for the entity. All of them are in memory
    /// until their transactions end.
    /// </remarks>
    public BrokerError TryReserveState(SessionLock held, byte[]? state, long limit)
    {
        var room = Math.Max(held.StateRoom, GetLength(state) - GetLength(held.Session!.State));
        var bytes = room - held.StateRoom;
        var error = size.TryReserve(bytes, GetPendingCharge(state) - bytes, limit);
        if (!error.IsSuccess)
        {
            CountRefusal(error);

            return error;
        }

        held.PendingStates++;
        SetRoom(held, room);

        return default;
    }

    /// <summary>
    /// Replaces the state of a session with one that has room from <see cref="TryReserveState"/>. Followed by
    /// <see cref="EndReservedState"/>.
    /// </summary>
    public void SetReservedState(SessionLock held, byte[]? state, long now)
    {
        // The entity counts the same bytes as before.
        var growth = GetLength(state) - GetLength(held.Session!.State);
        size.Add(0, growth);
        SetRoom(held, held.StateRoom - growth);
        Store(held.Session, state, now);
    }

    /// <summary>
    /// Returns what <see cref="TryReserveState"/> reserved. The room in the entity stays until no other state needs it. Also called
    /// after <see cref="Clear"/>, which has returned that room.
    /// </summary>
    public void EndReservedState(SessionLock held, byte[]? state)
    {
        var bytes = 0L;
        if (held.PendingStates > 0 && --held.PendingStates == 0)
        {
            bytes = held.StateRoom;
            SetRoom(held, 0);
        }

        size.Release(bytes, GetPendingCharge(state) - bytes);
    }

    /// <summary>Counts a state that did not fit. The log event follows after the lock.</summary>
    private void CountRefusal(BrokerError error)
    {
        if (error.Code == BrokerErrorCode.ServerBusy)
        {
            size.Memory.CountRefusal();
        }
    }

    private static long GetLength(byte[]? state) => state?.Length ?? 0;

    /// <summary>Returns the memory that a state takes while it waits for a commit.</summary>
    private static long GetPendingCharge(byte[]? state) => GetLength(state) + MemoryOverhead.GetPendingState(state);

    private void SetRoom(SessionLock held, long room)
    {
        if (room != held.StateRoom)
        {
            size.AddPending(room - held.StateRoom);
            held.StateRoom = room;
        }
    }

    private void Store(Session session, byte[]? state, long now)
    {
        _stateSize += GetLength(state) - GetLength(session.State);
        session.State = state;
        session.StateChangedTicks = now;
    }

    /// <summary>Removes everything and ends every lock.</summary>
    public void Clear()
    {
        foreach (var held in _locks.Values)
        {
            held.Session = null;
            held.Consumer = null;
            held.Delivered = default;
            held.Fetched = default;
            held.PendingCount = held.PendingStates = 0;

            // The room counts for the entity only. The memory belongs to the states that wait, and goes back with them.
            size.Release(held.StateRoom, -held.StateRoom);
            SetRoom(held, 0);
        }

        size.Release(_stateSize, _sessionOverhead + ((long)_messages.Count * MemoryOverhead.SessionMessage));
        _stateSize = _sessionOverhead = 0;
        _locks.Clear();
        _sessions.Clear();
        _messages.Clear();
        _delivered.Clear();
        _available = default;
        LimitMemory(_locks);
        LimitMemory(_sessions);
        LimitMemory(_messages);
        LimitMemory(_delivered);
    }

    private static Guid Encode(SessionLock sessionLock, long delivery)
    {
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteInt64LittleEndian(bytes, sessionLock.Id);
        BinaryPrimitives.WriteInt64LittleEndian(bytes[8..], delivery);

        return new Guid(bytes);
    }

    /// <summary>Puts a message in a group in the order of the numbers.</summary>
    /// <remarks>
    /// A new message goes to the end and a returned one normally to the start. In between, the nearest message of the group is
    /// searched in both directions. There is one on each side, so the search ends.
    /// </remarks>
    private static void Insert(
        ref LinkedItems<SessionMessage, SessionMessage.InGroup> list, SessionMessage message, SessionMessageGroup group)
    {
        message.Group = group;
        if (list.Last is null || message.Number > list.Last.Number)
        {
            list.AddLast(message);
            return;
        }

        if (message.Number < list.First!.Number)
        {
            list.InsertBefore(list.First, message);
            return;
        }

        var before = message.Previous!;
        var after = message.Next!;
        while (before.Group != group && after.Group != group)
        {
            before = before.Previous!;
            after = after.Next!;
            Debug.Assert(before is not null && after is not null, "The message is not between two of its group.");
        }

        list.InsertBefore(after.Group == group ? after : before.NextInGroup, message);
    }

    /// <summary>Gives memory back after a peak.</summary>
    private static void LimitMemory<TKey, TValue>(Dictionary<TKey, TValue> entries)
        where TKey : notnull
    {
        var enough = Math.Max(entries.Count, KeptEntries);
        if (entries.Capacity > 8 * enough)
        {
            Room.Trim(entries, 2 * enough);
        }
    }

    /// <summary>Finds a session, or creates it and returns true. The caller counts a new one in <see cref="EntitySize"/>.</summary>
    private bool TryAdd(string id, out Session session)
    {
        if (_sessions.TryGetValue(id, out var existing))
        {
            session = existing;
            return false;
        }

        Room.Ensure(_sessions, _sessions.Count + 1);
        AllocationFaults.BeforeAllocation();
        session = new Session(id);
        _sessions.Add(id, session);
        _sessionOverhead += MemoryOverhead.GetSession(id);

        return true;
    }

    private void AddMessage(long number, Session session, bool isScheduled)
    {
        Room.Ensure(_messages, _messages.Count + 1);
        AllocationFaults.BeforeAllocation();
        var message = new SessionMessage(number, session, isScheduled);
        _messages.Add(number, message);
        AddInOrder(session, message);
        session.MessageCount++;
        session.ScheduledCount += isScheduled ? 1 : 0;
    }

    /// <summary>
    /// Adds a message in the order of the numbers. Only one that a transaction scheduled can have a lower number than others, and it
    /// passes those that the session got since then.
    /// </summary>
    private static void AddInOrder(Session session, SessionMessage message)
    {
        SessionMessage? next = null;
        for (var last = session.Messages.Last; last is not null && last.Number > message.Number; last = last.Previous)
        {
            next = last;
        }

        session.Messages.InsertBefore(next, message);
    }

    private void LeaveGroup(SessionMessage message)
    {
        if (message.Group == SessionMessageGroup.Ready)
        {
            message.Session.Ready.Remove(message);
        }
        else if (message.Group is SessionMessageGroup.Delivered or SessionMessageGroup.Fetched)
        {
            var held = message.Session.Lock!;
            if (message.Group == SessionMessageGroup.Delivered)
            {
                held.Delivered.Remove(message);
            }
            else
            {
                held.Fetched.Remove(message);
            }

            _delivered.Remove(message.Token);
            LimitMemory(_delivered);
        }

        message.Group = SessionMessageGroup.None;
    }

    private void MakeUnavailable(Session session)
    {
        if (session.IsAvailable)
        {
            _available.Remove(session);
        }
    }

    /// <summary>Removes a session that has no message, no state and no lock.</summary>
    public void RemoveIfUnused(Session session)
    {
        if (session.MessageCount == 0 && session.State is null && session.Lock is null)
        {
            _sessions.Remove(session.Id);
            var overhead = MemoryOverhead.GetSession(session.Id);
            _sessionOverhead -= overhead;
            size.Release(0, overhead);
            LimitMemory(_sessions);
        }
    }
}

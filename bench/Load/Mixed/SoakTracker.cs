using System.Collections.Concurrent;
using System.Globalization;

namespace Route127.Bench.Load.Mixed;

/// <summary>What one delivery says about itself.</summary>
/// <param name="LockedAt">When the server locked the message, by the clock of the server.</param>
/// <param name="DeadLetterReason">Null unless the message came from a dead-letter queue.</param>
internal readonly record struct SoakDelivery(
    long Sequence, int Destination, int DeliveryCount, DateTimeOffset LockedAt, DateTimeOffset LockedUntil, string? DeadLetterReason = null);

/// <summary>
/// Checks that every accepted message arrives at each destination until it is settled, and never again without a reason. The
/// reasons are an abandoned message, a lock that has expired and a dead-lettered message. It remembers only the messages that
/// are under way, and for <see cref="LateLimit"/> those with a delivery that no receiver got.
/// </summary>
/// <param name="time">The clock of <see cref="LateLimit"/>.</param>
/// <remarks>
/// Deliveries can arrive in another order than the server made them. A client can keep messages in its buffer until long after
/// their lock has expired, when another receiver has already settled them. The .NET SDK does that when the process was paused
/// during a receive. The delivery count tells such a delivery from a message that came back.
/// </remarks>
internal sealed class SoakTracker(TimeProvider time)
{
    /// <summary>The reason that the server gives when a message was delivered too often.</summary>
    public const string MaxDeliveriesReason = "MaxDeliveryCountExceeded";

    /// <summary>Times on the wire have whole milliseconds.</summary>
    private static readonly TimeSpan Rounding = TimeSpan.FromMilliseconds(10);

    /// <summary>The client compares its own clock with the lock when it settles. Both run on one machine.</summary>
    private static readonly TimeSpan ClockDifference = TimeSpan.FromSeconds(1);

    /// <summary>What <see cref="Arrived"/> returns for a delivery that is older than one that has arrived.</summary>
    public const int Late = 0;

    /// <summary>
    /// How long after a message was settled a skipped delivery of it can arrive. The .NET SDK has returned one a minute after its
    /// lock had expired. Most never arrive, because their client has closed, so a long run must not wait for them.
    /// </summary>
    public static readonly TimeSpan LateLimit = TimeSpan.FromMinutes(10);

    /// <summary>The highest delivery count that has a bit in <see cref="Place"/>.</summary>
    private const int MaxCount = 63;

    private const int MaxExamples = 5;

    private readonly ConcurrentDictionary<long, Entry> _underWay = new();

    /// <summary>Settled messages with a delivery that can still arrive late. <see cref="ForgetOld"/> limits them.</summary>
    private readonly ConcurrentDictionary<long, Entry> _incomplete = new();
    private readonly ConcurrentQueue<string> _examples = new();
    private long _problems;
    private long _finished;
    private long _redelivered;
    private long _expired;
    private long _deadLettered;
    private long _unseen;
    private long _late;

    /// <summary>Messages that were sent and are not settled everywhere.</summary>
    public int UnderWay => _underWay.Count;

    /// <summary>Settled messages that are remembered because a delivery can still arrive late.</summary>
    public int Incomplete => _incomplete.Count;

    /// <summary>Messages that were settled everywhere.</summary>
    public long Finished => Interlocked.Read(ref _finished);

    /// <summary>Second and later arrivals that had a reason.</summary>
    public long Redelivered => Interlocked.Read(ref _redelivered);

    /// <summary>Locks that ended before the message was settled.</summary>
    public long Expired => Interlocked.Read(ref _expired);

    public long DeadLettered => Interlocked.Read(ref _deadLettered);

    /// <summary>
    /// Deliveries that the delivery count shows and that no receiver got before a later one. A client that closes can have such
    /// messages in its buffer.
    /// </summary>
    public long Unseen => Interlocked.Read(ref _unseen);

    /// <summary>Unseen deliveries that a receiver got after all, when their lock was over.</summary>
    public long LateArrivals => Interlocked.Read(ref _late);

    /// <summary>Arrivals and lost locks without a reason.</summary>
    public long Problems => Interlocked.Read(ref _problems);

    /// <summary>The first few problems in words.</summary>
    public IEnumerable<string> Examples => _examples;

    /// <summary>Call this before sending, because a message can arrive before its send returns.</summary>
    public void Sending(long sequence, int destinations) => _underWay[sequence] = new Entry(destinations);

    public void Accepted(long sequence)
    {
        if (_underWay.TryGetValue(sequence, out var entry))
        {
            lock (entry)
            {
                entry.IsAccepted = true;
                RemoveWhenFinished(sequence, entry);
            }
        }
    }

    /// <summary>
    /// Forgets the messages that were settled more than <see cref="LateLimit"/> ago. Any delivery of them is then a problem. Call
    /// this regularly.
    /// </summary>
    public void ForgetOld()
    {
        foreach (var (sequence, entry) in _incomplete)
        {
            if (time.GetElapsedTime(entry.SettledAt) > LateLimit)
            {
                _incomplete.TryRemove(sequence, out _);
            }
        }
    }

    /// <summary>
    /// Records an arrival. Returns the number of the delivery, which the other methods need, or null for a message that must
    /// not exist any more. Returns <see cref="Late"/> for a delivery that says nothing about the message any more. The server
    /// must refuse to settle that one.
    /// </summary>
    public int? Arrived(in SoakDelivery delivery, int maxDeliveries)
    {
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxDeliveries, MaxCount);

        // In this order, because a message that finishes is in the second one before it leaves the first.
        if (!_underWay.TryGetValue(delivery.Sequence, out var entry) && !_incomplete.TryGetValue(delivery.Sequence, out entry))
        {
            Report(delivery, "arrived after it was settled");
            return null;
        }

        lock (entry)
        {
            ref var place = ref entry.Places[delivery.Destination];
            var isDead = delivery.DeadLetterReason is not null;
            if (place.TakeUnseen(delivery.DeliveryCount, isDead))
            {
                if (entry.IsComplete)
                {
                    _incomplete.TryRemove(delivery.Sequence, out _);
                }

                if (delivery.LockedUntil > place.LockedAt + Rounding)
                {
                    Report(delivery, "was locked for two receivers at the same time");
                    return null;
                }

                Interlocked.Increment(ref _late);
                return Late;
            }

            if (place.State == State.Settled)
            {
                Report(delivery, "arrived after it was settled");
                return null;
            }

            if (place.State != State.Sent)
            {
                CheckReturn(delivery, place, maxDeliveries, isDead);
            }
            else if (isDead)
            {
                // Possible only when the deliveries before it never reached a receiver.
                CheckDeadLetter(delivery, place, maxDeliveries);
            }

            place.AddUnseen(delivery.DeliveryCount, isDead);
            if (!isDead)
            {
                Interlocked.Add(ref _unseen, Math.Max(0, delivery.DeliveryCount - place.DeliveryCount - 1));
            }
            else if (!place.IsDead)
            {
                Interlocked.Increment(ref _deadLettered);
            }

            place.DeliveryCount = Math.Max(place.DeliveryCount, delivery.DeliveryCount);
            place.LockedAt = delivery.LockedAt;
            place.IsDead |= isDead;
            place.State = State.Held;
            place.Until = delivery.LockedUntil;
            return ++place.Deliveries;
        }
    }

    /// <summary>The server has confirmed that the message is complete.</summary>
    public void Settled(long sequence, int destination)
    {
        if (_underWay.TryGetValue(sequence, out var entry))
        {
            lock (entry)
            {
                entry.Places[destination].State = State.Settled;
                RemoveWhenFinished(sequence, entry);
            }
        }
    }

    /// <summary>Call this before abandoning, because the message can arrive again before the answer.</summary>
    public void Abandoning(long sequence, int destination, int number) =>
        Change(sequence, destination, number, static (ref Place place) =>
        {
            place.State = State.Returning;
            place.Until = DateTimeOffset.MinValue;
        });

    /// <summary>Call this before dead-lettering, for the same reason.</summary>
    public void DeadLettering(long sequence, int destination, int number) =>
        Change(sequence, destination, number, static (ref Place place) => place.State = State.DeadLettering);

    /// <summary>The receiver does nothing with the message, so it must come back when its lock expires.</summary>
    public void LeftToExpire(long sequence, int destination, int number)
    {
        Interlocked.Increment(ref _expired);
        Change(sequence, destination, number, static (ref Place place) => place.State = State.Returning);
    }

    /// <summary>The server has completed a message whose lock had expired.</summary>
    public void CompletedTooLate(in SoakDelivery delivery) => Report(delivery, "was completed after its lock had expired");

    /// <summary>The server refused to settle the message because its lock is lost. It must then come back.</summary>
    public void LockLost(in SoakDelivery delivery, int number, DateTimeOffset now)
    {
        Interlocked.Increment(ref _expired);
        if (now < delivery.LockedUntil - ClockDifference)
        {
            Report(delivery, "lost its lock too early");
        }

        // The message can have arrived somewhere else already. Then this delivery says nothing about it any more.
        Change(delivery.Sequence, delivery.Destination, number, static (ref Place place) =>
        {
            place.State = State.Returning;
            place.Until = DateTimeOffset.MinValue;
        });
    }

    private delegate void PlaceChange(ref Place place);

    private void Change(long sequence, int destination, int number, PlaceChange change)
    {
        if (_underWay.TryGetValue(sequence, out var entry))
        {
            lock (entry)
            {
                ref var place = ref entry.Places[destination];
                if (place.Deliveries == number && place.State != State.Settled)
                {
                    change(ref place);
                }
            }
        }
    }

    private void CheckReturn(in SoakDelivery delivery, in Place place, int maxDeliveries, bool isDead)
    {
        if (isDead && !place.IsDead)
        {
            CheckDeadLetter(delivery, place, maxDeliveries);
        }
        else if (!isDead && (place.IsDead || place.State == State.DeadLettering))
        {
            Report(delivery, "arrived at its entity after it was dead-lettered");
            return;
        }

        if (place.State is State.Held or State.Returning && delivery.LockedAt + Rounding < place.Until)
        {
            Report(delivery, "arrived again while it was locked");
            return;
        }

        Interlocked.Increment(ref _redelivered);
        if (place.State == State.Held)
        {
            // The receiver was too slow, and has not noticed yet.
            Interlocked.Increment(ref _expired);
        }
    }

    private void CheckDeadLetter(in SoakDelivery delivery, in Place place, int maxDeliveries)
    {
        if (place.State != State.DeadLettering && !(delivery.DeadLetterReason == MaxDeliveriesReason && delivery.DeliveryCount >= maxDeliveries))
        {
            Report(delivery, $"was dead-lettered without a cause, with the reason '{delivery.DeadLetterReason}'");
        }
    }

    private void RemoveWhenFinished(long sequence, Entry entry)
    {
        if (!entry.IsAccepted || !Array.TrueForAll(entry.Places, static place => place.State == State.Settled))
        {
            return;
        }

        if (!entry.IsComplete)
        {
            entry.SettledAt = time.GetTimestamp();
            _incomplete[sequence] = entry;
        }

        if (_underWay.TryRemove(sequence, out _))
        {
            Interlocked.Increment(ref _finished);
        }
    }

    private void Report(in SoakDelivery delivery, string problem)
    {
        if (Interlocked.Increment(ref _problems) <= MaxExamples)
        {
            _examples.Enqueue(string.Create(
                CultureInfo.InvariantCulture,
                $"message {delivery.Sequence} for the {SoakPlan.StreamOf(delivery.Sequence)} stream, destination {delivery.Destination}, delivery count {delivery.DeliveryCount}, {problem}"));
        }
    }

    private enum State
    {
        /// <summary>It has not arrived yet.</summary>
        Sent,

        /// <summary>A receiver has it.</summary>
        Held,

        /// <summary>It must come back, but not before <see cref="Place.Until"/>.</summary>
        Returning,

        /// <summary>A receiver has asked for it to be dead-lettered.</summary>
        DeadLettering,

        Settled,
    }

    private struct Place
    {
        public State State;
        public DateTimeOffset Until;
        public DateTimeOffset LockedAt;
        public int Deliveries;

        /// <summary>The highest one that has arrived.</summary>
        public int DeliveryCount;
        public bool IsDead;

        // One bit for each delivery count that was skipped.
        private ulong _unseen;
        private ulong _unseenDead;

        public readonly bool IsComplete => (_unseen | _unseenDead) == 0;

        /// <summary>Records the deliveries that must have been made before this one. Call this before the other fields change.</summary>
        public void AddUnseen(int deliveryCount, bool isDead)
        {
            if (!IsDead)
            {
                _unseen |= Between(DeliveryCount + 1, deliveryCount);
            }

            if (isDead)
            {
                // Dead-lettering by a receiver keeps the count, so the dead-letter queue starts with the one of that delivery.
                _unseenDead |= Between(State == State.DeadLettering ? DeliveryCount : DeliveryCount + 1, deliveryCount);
            }
        }

        /// <summary>Returns whether a delivery was skipped until now. It can arrive only once.</summary>
        public bool TakeUnseen(int deliveryCount, bool isDead)
        {
            ref var unseen = ref isDead ? ref _unseenDead : ref _unseen;
            var bit = Between(deliveryCount, deliveryCount + 1);
            var isUnseen = (unseen & bit) != 0;
            unseen &= ~bit;
            return isUnseen;
        }

        /// <summary>The bits from one delivery count to another, without the last. Those above <see cref="MaxCount"/> have none.</summary>
        private static ulong Between(int from, int to)
        {
            var bits = 0UL;
            for (var count = Math.Max(from, 0); count < Math.Min(to, MaxCount + 1); count++)
            {
                bits |= 1UL << count;
            }

            return bits;
        }
    }

    private sealed class Entry(int destinations)
    {
        public Place[] Places { get; } = new Place[destinations];

        public bool IsAccepted { get; set; }

        /// <summary>When the message was settled everywhere. Set only for a message with a skipped delivery.</summary>
        public long SettledAt { get; set; }

        /// <summary>Whether every delivery that was made has arrived.</summary>
        public bool IsComplete => Array.TrueForAll(Places, static place => place.IsComplete);
    }
}

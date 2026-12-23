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
/// are under way.
/// </summary>
internal sealed class SoakTracker
{
    /// <summary>The reason that the server gives when a message was delivered too often.</summary>
    public const string MaxDeliveriesReason = "MaxDeliveryCountExceeded";

    /// <summary>Times on the wire have whole milliseconds.</summary>
    private static readonly TimeSpan Rounding = TimeSpan.FromMilliseconds(10);

    /// <summary>The client compares its own clock with the lock when it settles. Both run on one machine.</summary>
    private static readonly TimeSpan ClockDifference = TimeSpan.FromSeconds(1);

    private const int MaxExamples = 5;

    private readonly ConcurrentDictionary<long, Entry> _underWay = new();
    private readonly ConcurrentQueue<string> _examples = new();
    private long _problems;
    private long _finished;
    private long _redelivered;
    private long _expired;
    private long _deadLettered;
    private long _unseen;

    /// <summary>Messages that were sent and are not settled everywhere.</summary>
    public int UnderWay => _underWay.Count;

    /// <summary>Messages that were settled everywhere.</summary>
    public long Finished => Interlocked.Read(ref _finished);

    /// <summary>Second and later arrivals that had a reason.</summary>
    public long Redelivered => Interlocked.Read(ref _redelivered);

    /// <summary>Locks that ended before the message was settled.</summary>
    public long Expired => Interlocked.Read(ref _expired);

    public long DeadLettered => Interlocked.Read(ref _deadLettered);

    /// <summary>
    /// Deliveries that the delivery count shows and that no receiver got. A client that closes can have such messages in its
    /// buffer.
    /// </summary>
    public long Unseen => Interlocked.Read(ref _unseen);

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
    /// Records an arrival. Returns the number of the delivery, which the other methods need, or null for a message that must
    /// not exist any more.
    /// </summary>
    public int? Arrived(in SoakDelivery delivery, int maxDeliveries)
    {
        if (!_underWay.TryGetValue(delivery.Sequence, out var entry))
        {
            Report(delivery, "arrived after it was settled");
            return null;
        }

        lock (entry)
        {
            ref var place = ref entry.Places[delivery.Destination];
            if (place.State == State.Settled)
            {
                Report(delivery, "arrived after it was settled");
                return null;
            }

            var isDead = delivery.DeadLetterReason is not null;
            if (place.State != State.Sent)
            {
                CheckReturn(delivery, place, maxDeliveries, isDead);
            }
            else if (isDead)
            {
                // Possible only when the deliveries before it never reached a receiver.
                CheckDeadLetter(delivery, place, maxDeliveries);
            }

            if (!isDead)
            {
                Interlocked.Add(ref _unseen, Math.Max(0, delivery.DeliveryCount - place.DeliveryCount - 1));
                place.DeliveryCount = delivery.DeliveryCount;
            }
            else if (!place.IsDead)
            {
                Interlocked.Increment(ref _deadLettered);
            }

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
        if (entry.IsAccepted && Array.TrueForAll(entry.Places, static place => place.State == State.Settled)
            && _underWay.TryRemove(sequence, out _))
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
        public int Deliveries;
        public int DeliveryCount;
        public bool IsDead;
    }

    private sealed class Entry(int destinations)
    {
        public Place[] Places { get; } = new Place[destinations];

        public bool IsAccepted { get; set; }
    }
}

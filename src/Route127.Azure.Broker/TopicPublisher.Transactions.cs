using System.Diagnostics;
using System.Runtime.InteropServices;

namespace Route127.Azure.Broker;

/// <content>Publishes the messages of a <see cref="BrokerTransaction"/>.</content>
internal sealed partial class TopicPublisher
{
    /// <summary>Starts to publish messages that were accepted before. Takes over what is counted for them.</summary>
    public Prepared StartPrepared(long bytes, long overhead) => new(this, bytes, overhead);

    /// <summary>The copies of the messages of a transaction. Used by the thread that commits it.</summary>
    internal sealed class Prepared(TopicPublisher publisher, long bytes, long overhead)
    {
        private readonly Lists _lists = new();
        private TopicReservation _reservation = TopicReservation.ForAccepted(publisher.Topic.Size, bytes, overhead);

        /// <summary>
        /// Decides which copies each subscription gets. As for scheduled messages, no limit applies, and a rule that throws counts as
        /// one that fails. Called without any broker lock.
        /// </summary>
        public void Collect(ReadOnlySpan<EnqueueItem> items)
        {
            var error = publisher.Collect(items, _lists.StartDuplicates(items.Length), NoneHeld, areChunksHeld: false, _lists, ref _reservation);
            Debug.Assert(error.IsSuccess, "A message that was accepted is refused.");
        }

        /// <summary>Names the subscriptions that get copies.</summary>
        public void Include(TransactionCommit commit)
        {
            foreach (ref readonly var target in CollectionsMarshal.AsSpan(_lists.Targets))
            {
                commit.Include(target.Entity);
            }
        }

        /// <summary>
        /// Stores the copies, except those of duplicates, or none when there is no memory. Called under the locks of the topic and its
        /// subscriptions.
        /// </summary>
        public void Store(ReadOnlySpan<bool> isDuplicate, long firstNumber, long now)
        {
            var targets = CollectionsMarshal.AsSpan(_lists.Targets);
            var count = 0;
            try
            {
                for (; count < targets.Length; count++)
                {
                    ref var target = ref targets[count];
                    target = target with { Stored = target.Entity.StoreCommittedCopies(GetCopies(target), isDuplicate, firstNumber, now) };
                }
            }
            catch
            {
                Unstore(isDuplicate, count);
                throw;
            }
        }

        /// <summary>Undoes <see cref="Store"/>. Needs no memory. Called under the same hold of the locks.</summary>
        public void Unstore(ReadOnlySpan<bool> isDuplicate) => Unstore(isDuplicate, _lists.Targets.Count);

        /// <summary>Finishes <see cref="Store"/>. Needs no memory. Called under the same hold of the locks.</summary>
        public void Apply(ReadOnlySpan<bool> isDuplicate, TransactionCommit commit)
        {
            _reservation.Commit();
            _lists.HoldChunks();
            publisher.DropDuplicates(isDuplicate, _lists);
            foreach (ref readonly var target in CollectionsMarshal.AsSpan(_lists.Targets))
            {
                target.Entity.ApplyCopies(GetCopies(target), target.Stored, commit);
            }
        }

        private void Unstore(ReadOnlySpan<bool> isDuplicate, int count)
        {
            foreach (ref readonly var target in CollectionsMarshal.AsSpan(_lists.Targets)[..count])
            {
                target.Entity.RemoveCommittedCopies(GetCopies(target), isDuplicate, target.Stored);
            }
        }

        private ReadOnlySpan<TopicCopy> GetCopies(in Target target) =>
            CollectionsMarshal.AsSpan(_lists.Copies).Slice(target.Start, target.Count);

        /// <summary>Returns everything that is counted, because the transaction is rolled back.</summary>
        public void Release() => _reservation.Release();
    }

    private TopicEntity Topic => topic;
}

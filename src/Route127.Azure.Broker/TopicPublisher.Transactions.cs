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

        /// <summary>Stores the copies, except those of duplicates. Called under the locks of the topic and its subscriptions.</summary>
        public void Store(ReadOnlySpan<bool> isDuplicate, long firstNumber, TransactionCommit commit)
        {
            _reservation.Commit();
            _lists.HoldChunks();
            publisher.DropDuplicates(isDuplicate, _lists);
            var copies = CollectionsMarshal.AsSpan(_lists.Copies);
            foreach (ref readonly var target in CollectionsMarshal.AsSpan(_lists.Targets))
            {
                target.Entity.AddCommittedCopies(copies.Slice(target.Start, target.Count), firstNumber, commit);
            }
        }

        /// <summary>Returns everything that is counted, because the transaction is rolled back.</summary>
        public void Release() => _reservation.Release();
    }

    private TopicEntity Topic => topic;
}

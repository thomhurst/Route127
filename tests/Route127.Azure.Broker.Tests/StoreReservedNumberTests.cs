using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>Messages that get a number first and are stored later, as those that a transaction schedules.</summary>
public class StoreReservedNumberTests
{
    [Test]
    public async Task Message_is_stored_at_its_number_among_later_ones()
    {
        var store = new MessageStore(TestSize.Create());
        var first = store.SkipNumber();
        Add(store);
        var third = store.SkipNumber();
        Add(store);

        store.AddAt(third, new StoredMessage(TestMessages.CreateText("3")), StoredState.Ready, expiryTicks: 30);
        store.AddAt(first, new StoredMessage(TestMessages.CreateText("1")), StoredState.Ready);

        await Assert.That(store.Count).IsEqualTo(4);
        await Assert.That(store.GetExpiryTicks(third)).IsEqualTo(30);
        await Assert.That(TakeAll(store)).IsEquivalentTo([1L, 2, 3, 4], CollectionOrdering.Matching);
        await Assert.That(store.SizeInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Segment_that_was_never_needed_or_is_gone_is_created_in_its_place()
    {
        const int Slots = MessageSegment.SlotCount;
        var store = new MessageStore(TestSize.Create());
        Add(store);
        for (var i = 1; i < 3 * Slots; i++)
        {
            store.SkipNumber();
        }

        Add(store);
        var numbers = new long[] { (2 * Slots) + 5, Slots + 5, 5 };
        foreach (var number in numbers)
        {
            store.AddAt(number, new StoredMessage(TestMessages.CreateText()), StoredState.Ready);
        }

        await Assert.That(TakeAll(store))
            .IsEquivalentTo([1L, 5, Slots + 5, (2 * Slots) + 5, (3 * Slots) + 1], CollectionOrdering.Matching);
    }

    private static void Add(MessageStore store) => store.Add(new StoredMessage(TestMessages.CreateText()), StoredState.Ready);

    private static List<long> TakeAll(MessageStore store)
    {
        var numbers = new List<long>();
        while (store.TryFindReady(out var number))
        {
            numbers.Add(number);
            store.Remove(number);
        }

        return numbers;
    }
}

using Route127.Testing;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>The limits that the large messages of all connections share, without any connection.</summary>
public class LargeMessagesTests
{
    private const long Limit = 1000;

    private readonly FakeMemoryBudget _budget = new() { Limit = Limit };
    private readonly LargeMessages _messages;

    public LargeMessagesTests() => _messages = new LargeMessages(_budget);

    [Test]
    public async Task One_message_can_use_the_whole_budget()
    {
        var message = Start(10);

        await Assert.That(_messages.Add(message, Limit - 10)).IsNull();
        await Assert.That((_budget.Used, _messages.Bytes)).IsEqualTo((Limit, Limit));
        await Assert.That(_messages.Add(message, 1)).IsEqualTo(MemoryLimit.Budget);
        await Assert.That((_budget.Used, _messages.Bytes)).IsEqualTo((0L, 0L));
    }

    [Test]
    public async Task All_but_the_largest_share_a_quarter_of_the_budget()
    {
        var largest = Start(300);
        var first = Start(150);
        var second = Start(50);

        await Assert.That(_messages.Add(second, 50)).IsNull();
        await Assert.That(_messages.Add(second, 1)).IsEqualTo(MemoryLimit.Connection);

        // It has made room for the first, but not for more than the quarter.
        await Assert.That(_messages.Add(first, 100)).IsNull();
        await Assert.That(_messages.Add(largest, 400)).IsNull();
        await Assert.That(_messages.Add(first, 1)).IsEqualTo(MemoryLimit.Connection);
        await Assert.That((_budget.Used, _messages.Bytes)).IsEqualTo((700L, 700L));
    }

    [Test]
    public async Task The_next_largest_can_use_the_budget_once_the_largest_has_ended()
    {
        var largest = Start(600);
        var other = Start(250);

        _messages.End(largest, isReleased: true);

        await Assert.That(_messages.Add(other, Limit - 250)).IsNull();
    }

    [Test]
    public async Task Bytes_that_are_taken_over_stay_counted()
    {
        var message = Start(600);

        _messages.End(message, isReleased: false);
        await Assert.That((_budget.Used, _messages.Bytes)).IsEqualTo((600L, 0L));

        _messages.Release(600);
        await Assert.That(_budget.Used).IsEqualTo(0);
    }

    // Two messages that have half of the budget each must not both wait for the other, and not both fail.
    [Test]
    public async Task Messages_of_the_same_size_do_not_fail_together()
    {
        var first = Start(200);
        var second = Start(200);
        await Assert.That(_messages.Add(first, 1)).IsNull();
        await Assert.That(_messages.Add(second, 51)).IsEqualTo(MemoryLimit.Connection);

        await Assert.That(_messages.Add(first, Limit - 201)).IsNull();
    }

    [Test]
    public async Task Whatever_the_order_is_a_message_that_fits_alone_fails_only_because_of_another()
    {
        var random = new Random(393);
        for (var round = 0; round < 2000; round++)
        {
            var sizes = Enumerable.Range(0, random.Next(1, 6)).ToDictionary(_ => Start(10), _ => random.Next(10, (int)Limit + 1));
            var completed = 0;
            while (sizes.Count > 0)
            {
                var (message, size) = sizes.ElementAt(random.Next(sizes.Count));
                var isComplete = message.Bytes == size;
                if (isComplete)
                {
                    _messages.End(message, isReleased: true);
                    completed++;
                }
                else if (_messages.Add(message, Math.Min(random.Next(1, 200), size - message.Bytes)) is null)
                {
                    continue;
                }
                else if (sizes.Count == 1)
                {
                    Assert.Fail($"The only message of round {round} failed.");
                }

                sizes.Remove(message);
            }

            await Assert.That(completed).IsGreaterThan(0);
            await Assert.That((_budget.Used, _messages.Bytes)).IsEqualTo((0L, 0L));
        }
    }

    [Test]
    public async Task At_least_one_of_the_messages_that_arrive_at_the_same_time_completes()
    {
        const int Threads = 8;
        const int Rounds = 500;
        var completed = new int[Rounds];
        using var barrier = new Barrier(Threads);

        await Task.WhenAll(Enumerable.Range(0, Threads).Select(_ => Task.Factory.StartNew(
            () =>
            {
                for (var round = 0; round < Rounds; round++)
                {
                    // Each fits alone, and no two fit together.
                    barrier.SignalAndWait();
                    var message = Start(10);
                    barrier.SignalAndWait();
                    while (message.Bytes < 900 && _messages.Add(message, 10) is null)
                    {
                    }

                    if (message.Bytes == 900)
                    {
                        Interlocked.Increment(ref completed[round]);
                        _messages.End(message, isReleased: true);
                    }
                }
            },
            TaskCreationOptions.LongRunning)));

        await Assert.That(completed.Min()).IsGreaterThan(0);
        await Assert.That((_budget.Used, _messages.Bytes)).IsEqualTo((0L, 0L));
    }

    private LargeMessage Start(long bytes)
    {
        _budget.Add(bytes);

        return _messages.Start(bytes);
    }
}

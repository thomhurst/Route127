using System.Collections.Concurrent;
using Route127.Testing;
using Route127.Tests.Shared;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>Forwards on the thread pool, as in production.</summary>
public class ForwardingConcurrencyTests
{
    private static TimeSpan Limit => TestWait.Limit;

    [Test]
    [Arguments(1)]
    [Arguments(4)]
    public async Task Messages_through_a_chain_of_three_all_arrive_once(int senders)
    {
        const int Messages = 10_000;
        var fixture = new ForwardingFixture(runForwarders: true);
        var target = fixture.CreateQueue("third");
        fixture.CreateQueue("second", "third");
        var source = fixture.CreateQueue("first", "second");
        var sink = new CountingSink(Messages);
        BrokerFixture.Require(target.AddConsumer(sink, new ConsumerOptions(ReceiveMode.ReceiveAndDelete))).UpdateCredit(uint.MaxValue, drain: false);

        await Task.WhenAll(Enumerable.Range(0, senders).Select(sender => Task.Run(() =>
        {
            for (var i = sender; i < Messages; i += senders)
            {
                BrokerFixture.Require(source.Enqueue(new EncodedMessage(BitConverter.GetBytes(i), default), default).Error);
            }
        })));
        await sink.Completed.WaitAsync(Limit);

        // Each sender's messages also keep their order.
        for (var sender = 0; sender < senders; sender++)
        {
            await Assert.That(sink.Received.Where(number => number % senders == sender))
                .IsEquivalentTo(Enumerable.Range(0, Messages / senders).Select(i => (i * senders) + sender), CollectionOrdering.Matching);
        }

        await Assert.That(sink.Received.Count).IsEqualTo(Messages);
    }

    [Test]
    public async Task Circle_ends_on_the_thread_pool()
    {
        const int Messages = 2_000;
        var fixture = new ForwardingFixture(runForwarders: true);
        var first = fixture.CreateQueue("first");
        var second = fixture.CreateQueue("second", "first");
        fixture.Update("first", queue => queue with { ForwardTo = "second" });
        var sink = new CountingSink(2 * Messages);
        foreach (var queue in (MessageEntity[])[first, second])
        {
            BrokerFixture.Require(queue.DeadLetterQueue!.AddConsumer(sink, new ConsumerOptions(ReceiveMode.ReceiveAndDelete)))
                .UpdateCredit(uint.MaxValue, drain: false);
        }

        await Task.WhenAll(
            Task.Run(() => SendMany(first, Messages, 0)),
            Task.Run(() => SendMany(second, Messages, Messages)));
        await sink.Completed.WaitAsync(Limit);

        await Assert.That(sink.Received.Distinct().Count()).IsEqualTo(2 * Messages);
        await Assert.That(sink.Received.Count).IsEqualTo(2 * Messages);
    }

    [Test]
    public async Task Deleting_and_changing_entities_during_forwarding_neither_fails_nor_deadlocks()
    {
        var fixture = new ForwardingFixture(runForwarders: true);
        fixture.CreateQueue("target");
        fixture.Subscribe("topic", "sub", "target", "target");
        fixture.CreateQueue("source", "topic", "target");
        using var end = new CancellationTokenSource();
        var senders = Enumerable.Range(0, 3).Select(_ => Task.Run(() =>
        {
            while (!end.IsCancellationRequested)
            {
                foreach (var name in (string[])["source", "topic", "target"])
                {
                    if (fixture.Broker.Broker.TryGetEntity(name, out var entity))
                    {
                        entity.Enqueue(TestMessages.CreateText(), default);
                    }
                }
            }
        })).ToArray();

        await Task.Run(() =>
        {
            for (var i = 0; i < 300; i++)
            {
                fixture.Namespace.DeleteQueue("target");
                fixture.Namespace.DeleteQueue("source");
                fixture.Namespace.DeleteTopic("topic");
                fixture.CreateQueue("target");
                fixture.Subscribe("topic", "sub", "target", "target");
                fixture.CreateQueue("source", "topic", "target");
                fixture.Update("source", queue => queue with { ForwardTo = "target" });
                fixture.Update("target", queue => queue with { ForwardTo = "source" });
                fixture.GetInfo("source");
                fixture.GetInfo("topic");
            }
        }).WaitAsync(Limit);
        end.Cancel();
        await Task.WhenAll(senders).WaitAsync(Limit);

        // Everything still works.
        fixture.Namespace.DeleteQueue("source");
        fixture.CreateQueue("last");
        var sink = new CountingSink(1);
        BrokerFixture.Require(fixture.Get("last").AddConsumer(sink, new ConsumerOptions(ReceiveMode.ReceiveAndDelete)))
            .UpdateCredit(1, drain: false);
        SendMany(fixture.CreateQueue("source", "last"), 1, 0);
        await sink.Completed.WaitAsync(Limit);
    }

    // The parent changes the setting without the lock of its subqueue, so the change can come in the middle of a claim.
    [Test]
    public async Task Claim_from_a_dead_letter_subqueue_has_a_destination_while_the_setting_is_removed()
    {
        const int Claims = 200_000;
        var fixture = new ForwardingFixture();
        fixture.CreateQueue("target");
        var source = fixture.CreateQueue("source", deadLettersTo: "target");
        fixture.SendAndDeadLetter("source");
        var subqueue = source.DeadLetterQueue!;
        var now = fixture.Broker.Clock.GetUtcNow().UtcTicks;
        using var end = new CancellationTokenSource();
        var changes = Task.Run(() =>
        {
            while (!end.IsCancellationRequested)
            {
                fixture.Update("source", queue => queue with { ForwardDeadLetteredMessagesTo = "" });
                fixture.Update("source", queue => queue with { ForwardDeadLetteredMessagesTo = "target" });
            }
        });

        var claimed = 0;
        var withoutDestination = 0;
        var claims = Task.Run(() =>
        {
            while (claimed < Claims && !end.IsCancellationRequested)
            {
                lock (subqueue.SyncRoot)
                {
                    if (subqueue.TryClaimTransfer(now: 0, out var transfer))
                    {
                        claimed++;
                        withoutDestination += transfer.Destination is null ? 1 : 0;
                        subqueue.ReturnTransfer(transfer.Number, now);
                    }
                }
            }
        });
        try
        {
            await claims.WaitAsync(Limit);
        }
        finally
        {
            end.Cancel();
        }

        await changes.WaitAsync(Limit);

        await Assert.That(claimed).IsEqualTo(Claims);
        await Assert.That(withoutDestination).IsEqualTo(0);
    }

    private static void SendMany(MessageEntity queue, int count, int first)
    {
        for (var i = first; i < first + count; i++)
        {
            BrokerFixture.Require(queue.Enqueue(new EncodedMessage(BitConverter.GetBytes(i), default), default).Error);
        }
    }

    /// <summary>Records the number in each message, and completes with the last expected one.</summary>
    private sealed class CountingSink(int expected) : IDeliverySink
    {
        private readonly TaskCompletionSource _completed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ConcurrentQueue<int> Received { get; } = new();

        public Task Completed => _completed.Task;

        public bool TryDeliver(in OutgoingDelivery delivery)
        {
            Received.Enqueue(BitConverter.ToInt32(delivery.Message.Bytes.Span));
            if (Received.Count == expected)
            {
                _completed.TrySetResult();
            }

            return true;
        }

        public void OnDrained()
        {
        }

        public void OnClosed(BrokerError reason)
        {
        }
    }
}

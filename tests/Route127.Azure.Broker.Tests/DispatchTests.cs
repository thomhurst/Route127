using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

public class DispatchTests
{
    [Test]
    public async Task Consumer_receives_nothing_without_credit()
    {
        var fixture = new EntityFixture();
        var sink = new RecordingDeliverySink();
        var consumer = fixture.AddConsumer(sink);
        fixture.Send();

        await Assert.That(sink.Deliveries).IsEmpty();
        consumer.UpdateCredit(1, drain: false);
        await Assert.That(sink.Numbers()).IsEquivalentTo([1L]);
    }

    [Test]
    public async Task Waiting_consumer_receives_a_message_when_it_is_sent()
    {
        var fixture = new EntityFixture();
        var sink = new RecordingDeliverySink();
        fixture.AddConsumer(sink, credit: 2);

        fixture.SendMany(3);

        await Assert.That(sink.Numbers()).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([3L]);
    }

    [Test]
    public async Task Two_consumers_take_turns()
    {
        var fixture = new EntityFixture();
        var (first, second) = (new RecordingDeliverySink(), new RecordingDeliverySink());
        fixture.AddConsumer(first, credit: 10);
        fixture.AddConsumer(second, credit: 10);
        var message = TestMessages.CreateText();

        fixture.Entity.EnqueueBatch([.. Enumerable.Repeat(new EnqueueItem(message, default), 20)], new long[20]);

        await Assert.That(first.Numbers()).IsEquivalentTo(DeliveryExtensions.Range(1, 20).Where(number => number % 2 == 1), CollectionOrdering.Matching);
        await Assert.That(second.Numbers()).IsEquivalentTo(DeliveryExtensions.Range(1, 20).Where(number => number % 2 == 0), CollectionOrdering.Matching);
    }

    [Test]
    public async Task More_credit_does_not_change_whose_turn_it_is()
    {
        var fixture = new EntityFixture();
        var (first, second) = (new RecordingDeliverySink(), new RecordingDeliverySink());
        var consumer = fixture.AddConsumer(first, credit: 1);
        fixture.AddConsumer(second, credit: 1);

        consumer.UpdateCredit(5, drain: false);
        fixture.Send();

        await Assert.That(first.Numbers()).IsEquivalentTo([1L]);
        await Assert.That(second.Deliveries).IsEmpty();
    }

    [Test]
    public async Task Credit_for_50_delivers_50_of_100_messages_at_once()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(100);
        var sink = new RecordingDeliverySink();

        fixture.AddConsumer(sink, credit: 50);

        await Assert.That(sink.Numbers()).IsEquivalentTo(DeliveryExtensions.Range(1, 50), CollectionOrdering.Matching);
    }

    [Test]
    [Arguments(ReceiveMode.PeekLock)]
    [Arguments(ReceiveMode.ReceiveAndDelete)]
    public async Task Refused_delivery_leaves_the_message_in_place_and_uses_no_credit(ReceiveMode mode)
    {
        var fixture = new EntityFixture();
        fixture.SendMany(2);
        var sink = new RecordingDeliverySink { Capacity = 0 };
        var consumer = fixture.AddConsumer(sink, credit: 2, mode);

        await Assert.That(sink.Refusals).IsEqualTo(1);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);

        sink.Capacity = int.MaxValue;
        consumer.NotifyWritable();

        await Assert.That(sink.Numbers()).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Consumer_with_a_full_sink_is_skipped_until_it_has_room()
    {
        var fixture = new EntityFixture();
        var (full, other) = (new RecordingDeliverySink { Capacity = 0 }, new RecordingDeliverySink());
        var consumer = fixture.AddConsumer(full, credit: 2);
        var otherConsumer = fixture.AddConsumer(other, credit: 3);

        fixture.SendMany(3);

        await Assert.That(other.Numbers()).IsEquivalentTo([1L, 2L, 3L], CollectionOrdering.Matching);
        await Assert.That(full.Refusals).IsEqualTo(1);

        // New credit does not mean new room.
        full.Capacity = int.MaxValue;
        consumer.UpdateCredit(2, drain: false);
        fixture.SendMany(3);
        await Assert.That(full.Deliveries).IsEmpty();

        consumer.NotifyWritable();
        await Assert.That(full.Numbers()).IsEquivalentTo([4L, 5L], CollectionOrdering.Matching);
        otherConsumer.Close();
    }

    [Test]
    public async Task Peek_lock_keeps_the_message_and_does_not_offer_it_again()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        var (first, second) = (new RecordingDeliverySink(), new RecordingDeliverySink());

        fixture.AddConsumer(first, credit: 5, ReceiveMode.PeekLock);
        fixture.AddConsumer(second, credit: 5, ReceiveMode.PeekLock);

        await Assert.That(first.Numbers()).IsEquivalentTo([1L]);
        await Assert.That(second.Deliveries).IsEmpty();
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([1L]);
    }

    [Test]
    public async Task Message_that_is_available_again_comes_before_later_ones_across_segments()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(3000);
        var locking = new RecordingDeliverySink();
        fixture.AddConsumer(locking, credit: 2500, ReceiveMode.PeekLock);

        // The cursor is in the third segment. These are in the second and the first.
        fixture.Settle(locking.Deliveries[1499], SettlementKind.Release);
        fixture.Settle(locking.Deliveries[6], SettlementKind.Release);
        var sink = new RecordingDeliverySink();
        fixture.AddConsumer(sink, credit: 4);

        await Assert.That(sink.Numbers()).IsEquivalentTo([7L, 1500L, 2501L, 2502L], CollectionOrdering.Matching);
        await Assert.That(sink.Deliveries[0].EnqueuedTime).IsEqualTo(locking.Deliveries[6].EnqueuedTime);
    }

    [Test]
    public async Task Message_that_is_available_again_goes_to_a_waiting_consumer()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        var sink = new RecordingDeliverySink();
        fixture.AddConsumer(sink, credit: 2, ReceiveMode.PeekLock);

        await Assert.That(fixture.Settle(sink.Deliveries[0], SettlementKind.Release)).IsEqualTo(BrokerErrorCode.None);
        await Assert.That(sink.Numbers()).IsEquivalentTo([1L, 1L]);
    }

    [Test]
    public async Task Drain_on_an_empty_entity_ends_at_once_without_credit()
    {
        var fixture = new EntityFixture();
        var sink = new RecordingDeliverySink();
        var consumer = fixture.AddConsumer(sink);

        consumer.UpdateCredit(10, drain: true);
        fixture.Send();

        await Assert.That(sink.DrainedCalls).IsEqualTo(1);
        await Assert.That(sink.Deliveries).IsEmpty();
    }

    [Test]
    public async Task Drain_delivers_the_available_messages_first()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(3);
        var sink = new RecordingDeliverySink();
        var consumer = fixture.AddConsumer(sink);

        consumer.UpdateCredit(10, drain: true);
        fixture.Send();

        await Assert.That(sink.Numbers()).IsEquivalentTo([1L, 2L, 3L], CollectionOrdering.Matching);
        await Assert.That(sink.DrainedCalls).IsEqualTo(1);
    }

    [Test]
    public async Task Drain_with_a_full_sink_ends_and_keeps_the_messages()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(3);
        var sink = new RecordingDeliverySink { Capacity = 1 };
        var consumer = fixture.AddConsumer(sink);

        consumer.UpdateCredit(10, drain: true);
        sink.Capacity = int.MaxValue;
        consumer.NotifyWritable();

        await Assert.That(sink.DrainedCalls).IsEqualTo(1);
        await Assert.That(sink.Numbers()).IsEquivalentTo([1L]);
        await Assert.That(fixture.Peek().Numbers()).IsEquivalentTo([2L, 3L], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Consumer_receives_nothing_after_its_credit_is_revoked()
    {
        var fixture = new EntityFixture();
        var sink = new RecordingDeliverySink();
        var consumer = fixture.AddConsumer(sink, credit: 5);

        consumer.UpdateCredit(0, drain: false);
        fixture.Send();

        await Assert.That(sink.Deliveries).IsEmpty();
        await Assert.That(sink.DrainedCalls).IsEqualTo(0);
    }

    [Test]
    public async Task Consumer_receives_nothing_after_it_is_closed()
    {
        var fixture = new EntityFixture();
        var (closedSink, sink) = (new RecordingDeliverySink(), new RecordingDeliverySink());
        var consumer = fixture.AddConsumer(closedSink, credit: 5);
        fixture.AddConsumer(sink, credit: 5);

        consumer.Close();
        consumer.Close();
        consumer.UpdateCredit(5, drain: true);
        fixture.SendMany(2);

        await Assert.That(closedSink.Deliveries).IsEmpty();
        await Assert.That(closedSink.DrainedCalls).IsEqualTo(0);
        await Assert.That(closedSink.ClosedReasons).IsEmpty();
        await Assert.That(sink.Numbers()).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Consumer_cannot_name_a_session_on_an_entity_without_sessions()
    {
        var fixture = new EntityFixture();
        var session = (await new FakeSessionManager().AcceptAsync("session", TimeSpan.Zero, CancellationToken.None)).Value;

        var result = fixture.Entity.AddConsumer(new RecordingDeliverySink(), new ConsumerOptions(ReceiveMode.PeekLock, session));

        await Assert.That(result.Error.Code).IsEqualTo(BrokerErrorCode.NotAllowed);
    }

    [Test]
    public async Task Concurrent_producers_consumers_and_peekers_deliver_each_message_once_and_in_order()
    {
        const int Producers = 4;
        const int Consumers = 4;
        const int Peekers = 2;
        const int MessagesPerProducer = 10_000;
        var fixture = new EntityFixture();
        var message = TestMessages.CreateText();
        RecordingDeliverySink[] sinks = [.. Enumerable.Range(0, Consumers).Select(_ => new RecordingDeliverySink())];
        IConsumer[] consumers = [.. sinks.Select(sink => fixture.AddConsumer(sink))];
        var peeksInOrder = true;
        using var start = new Barrier(Producers + Consumers + Peekers);

        var producing = Enumerable.Range(0, Producers).Select(_ => RunOnThread(() =>
        {
            for (var i = 0; i < MessagesPerProducer; i++)
            {
                fixture.Send(message);
            }
        }));
        var consuming = Enumerable.Range(0, Consumers).Select(index => RunOnThread(() =>
        {
            for (var i = 0; i < 2000; i++)
            {
                sinks[index].Capacity = i % 5;
                consumers[index].NotifyWritable();
                consumers[index].UpdateCredit((uint)(i % 7), drain: i % 11 == 0);
            }
        }));
        var peeking = Enumerable.Range(0, Peekers).Select(_ => RunOnThread(() =>
        {
            for (var i = 0; i < 500; i++)
            {
                var numbers = fixture.Peek(from: i * 20, max: 50).Numbers();
                if (!numbers.SequenceEqual(numbers.Order().Distinct()))
                {
                    Volatile.Write(ref peeksInOrder, false);
                }
            }
        }));
        await Task.WhenAll(producing.Concat(consuming).Concat(peeking));

        foreach (var (sink, consumer) in sinks.Zip(consumers))
        {
            sink.Capacity = int.MaxValue;
            consumer.NotifyWritable();
            consumer.UpdateCredit(uint.MaxValue, drain: false);
        }

        await Assert.That(peeksInOrder).IsTrue();
        await Assert.That(sinks.All(sink => sink.Numbers().SequenceEqual(sink.Numbers().Order()))).IsTrue();
        await Assert.That(sinks.SelectMany(sink => sink.Numbers()).Order())
            .IsEquivalentTo(DeliveryExtensions.Range(1, Producers * MessagesPerProducer), CollectionOrdering.Matching);
        await Assert.That(fixture.Entity.SizeInBytes).IsEqualTo(0);

        Task RunOnThread(Action action) => Task.Factory.StartNew(
            () =>
            {
                start.SignalAndWait();
                action();
            },
            TestContext.Current!.Execution.CancellationToken, TaskCreationOptions.LongRunning, TaskScheduler.Default);
    }
}

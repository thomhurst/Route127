// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_queues.py (test_queue_by_queue_client_peek_auto_increment,
//   test_queue_by_queue_client_peek_auto_increment_multiple)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs (PeekSingleMessage, AbandonMessages,
//   ReceiveMessagesInReceiveAndDeleteMode, ReceiveSingleMessageInReceiveAndDeleteMode)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/receiver_test.go (TestReceiverPeek, TestReceiverReceiveAndDeleteDoesNotLoseMessages)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>
/// Live tests of the SDKs, as calls to the broker. An SDK receiver remembers where its last peek ended; here the test passes
/// that number.
/// </summary>
public class SdkRetrievalTests
{
    [Test]
    public async Task Peeks_of_one_message_walk_the_sequence_numbers()
    {
        var fixture = new EntityFixture();
        EncodedMessage[] sent = [.. Enumerable.Range(0, 3).Select(index => TestMessages.CreateText($"Handler message no. {index}"))];
        foreach (var message in sent)
        {
            fixture.Send(message);
        }

        for (var index = 0; index < 3; index++)
        {
            var peeked = fixture.Peek(from: index + 1, max: 1).Single();

            await Assert.That(peeked.SequenceNumber).IsEqualTo(index + 1);
            await Assert.That(peeked.Message).IsSameReferenceAs(sent[index]);
        }
    }

    [Test]
    public async Task Peeks_of_two_messages_walk_the_sequence_numbers()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(4);

        var first = fixture.Peek(max: 2);
        var second = fixture.Peek(from: first[^1].SequenceNumber + 1, max: 2);

        await Assert.That(first.Numbers()).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
        await Assert.That(second.Numbers()).IsEquivalentTo([3L, 4L], CollectionOrdering.Matching);
    }

    [Test]
    public async Task Peek_after_the_first_message_returns_the_second()
    {
        var fixture = new EntityFixture();
        fixture.Send();
        var second = TestMessages.CreateText("second");
        fixture.Send(second);

        var first = fixture.Peek(max: 1).Single();
        var next = fixture.Peek(from: first.SequenceNumber + 1, max: 1).Single();

        await Assert.That(next.Message).IsSameReferenceAs(second);
    }

    [Test]
    public async Task Peek_past_the_end_returns_nothing()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(3);
        fixture.AddConsumer(new RecordingDeliverySink(), credit: 1, ReceiveMode.PeekLock);
        fixture.Entity.TryUnlock(1);

        var first = fixture.Peek(max: 2);
        var second = fixture.Peek(from: 3, max: 2);
        var again = fixture.Peek(from: second.Single().SequenceNumber, max: 1);
        var past = fixture.Peek(from: 4, max: 1);

        await Assert.That(first.Numbers()).IsEquivalentTo([1L, 2L], CollectionOrdering.Matching);
        await Assert.That(again.Single().Message).IsSameReferenceAs(second.Single().Message);
        await Assert.That(past).IsEmpty();
    }

    [Test]
    public async Task Peek_returns_messages_that_were_made_available_again_in_their_original_order()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(10);
        var sink = new RecordingDeliverySink();
        fixture.AddConsumer(sink, credit: 10, ReceiveMode.PeekLock);

        foreach (var number in sink.Numbers())
        {
            fixture.Entity.TryUnlock(number);
        }

        await Assert.That(fixture.Peek(max: 10).Numbers()).IsEquivalentTo(DeliveryExtensions.Range(1, 10), CollectionOrdering.Matching);
    }

    [Test]
    [Arguments(1)]
    [Arguments(10)]
    public async Task Receive_and_delete_returns_messages_in_order_and_leaves_the_queue_empty(int count)
    {
        var fixture = new EntityFixture();
        fixture.SendMany(count);
        var sink = new RecordingDeliverySink();

        fixture.AddConsumer(sink, credit: (uint)count);

        await Assert.That(sink.Numbers()).IsEquivalentTo(DeliveryExtensions.Range(1, count), CollectionOrdering.Matching);
        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(fixture.Entity.SizeInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Closing_a_receive_and_delete_consumer_loses_no_message()
    {
        const int Total = 3000;
        var fixture = new EntityFixture();
        fixture.SendMany(Total);
        var first = new RecordingDeliverySink { Capacity = 1700 };
        var second = new RecordingDeliverySink();

        var closed = fixture.AddConsumer(first, credit: Total);
        closed.Close();
        first.Capacity = int.MaxValue;
        closed.NotifyWritable();
        fixture.AddConsumer(second, credit: Total);

        await Assert.That(first.Deliveries.Count).IsEqualTo(1700);
        await Assert.That(first.Numbers().Concat(second.Numbers())).IsEquivalentTo(DeliveryExtensions.Range(1, Total), CollectionOrdering.Matching);
    }
}

// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Receiver/ReceiverLiveTests.cs (CompleteMessages, AbandonMessages,
//   DeadLetterMessages, DeadLetterMessagesModifiesProperties)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-go at 534275c0903d028c52e654a4208bd4b8eadc3b21
//   sdk/messaging/azservicebus/receiver_test.go (TestReceiverAbandon, TestReceiver_RenewMessageLock,
//   TestReceiverMessageLockExpires)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-js at e280a953df3c08ff06a810cb9d1320421d6604ee
//   sdk/servicebus/service-bus/test/internal/streamingReceiver.spec.ts (Multiple abandons until maxDeliveryCount)
//   sdk/servicebus/service-bus/test/public/propsToModify.spec.ts (dead lettering a typical received message, abandoning a
//   typical received message)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/test_queues.py (test_queue_message_expiry, sub_test_releasing_messages)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using Route127.Testing;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Broker.Tests;

/// <summary>Live tests of the SDKs, as calls to the broker. Where they sleep, the test moves the clock.</summary>
public class SdkSettlementTests
{
    [Test]
    public async Task Completed_messages_are_gone()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(10);

        foreach (var delivery in fixture.Lock(max: 10))
        {
            await Assert.That(fixture.Settle(delivery, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
        }

        await Assert.That(fixture.Peek()).IsEmpty();
        await Assert.That(fixture.Entity.SizeInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Abandoned_messages_are_back_in_their_original_order()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(10);
        var deliveries = fixture.Lock(max: 10);
        await Assert.That(deliveries.All(delivery => delivery.DeliveryCount == 0)).IsTrue();

        foreach (var delivery in deliveries)
        {
            fixture.Settle(delivery, SettlementKind.Abandon);
        }

        await Assert.That(fixture.Peek(max: 10).Numbers()).IsEquivalentTo(DeliveryExtensions.Range(1, 10), CollectionOrdering.Matching);
        await Assert.That(fixture.Lock(max: 10).Numbers()).IsEquivalentTo(DeliveryExtensions.Range(1, 10), CollectionOrdering.Matching);
    }

    [Test]
    public async Task Abandoned_message_can_be_received_and_completed()
    {
        var fixture = new EntityFixture();
        fixture.Send("send and abandon test");

        fixture.Settle(fixture.Lock().Single(), SettlementKind.Abandon);

        await Assert.That(fixture.Settle(fixture.Lock().Single(), SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    public async Task Dead_lettered_messages_arrive_in_order_and_leave_the_queue_empty()
    {
        var fixture = new EntityFixture();
        EncodedMessage[] sent = [.. Enumerable.Range(0, 10).Select(index => TestMessages.CreateText($"{index}"))];
        foreach (var message in sent)
        {
            fixture.Send(message);
        }

        foreach (var delivery in fixture.Lock(max: 10))
        {
            fixture.Settle(delivery, SettlementKind.DeadLetter);
        }

        await Assert.That(fixture.Peek()).IsEmpty();
        var dead = fixture.Lock(max: 10, fixture.DeadLetterQueue);
        await Assert.That(dead.Select(delivery => delivery.Message)).IsEquivalentTo(sent, CollectionOrdering.Matching);
        foreach (var delivery in dead)
        {
            fixture.DeadLetterQueue.Settle(delivery.LockToken, new Settlement(SettlementKind.Complete));
        }

        await Assert.That(fixture.DeadLetterQueue.Peek(0, null, new OutgoingDelivery[1]).Value).IsEqualTo(0);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Reason_and_description_come_from_the_arguments_or_from_the_properties(bool setInProperties)
    {
        var fixture = new EntityFixture();
        fixture.Send();
        var settlement = setInProperties
            ? new Settlement(SettlementKind.DeadLetter)
            {
                PropertiesToModify =
                [
                    new("DeadLetterReason", false, false, PropertyValue.FromString("a reason")),
                    new("DeadLetterErrorDescription", false, false, PropertyValue.FromString("a description")),
                ],
            }
            : new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "a reason", DeadLetterDescription = "a description" };

        fixture.Settle(fixture.Lock().Single(), settlement);

        var message = fixture.DeadLetterQueue.PeekOne().Message;
        await Assert.That(fixture.GetProperty(message, "DeadLetterReason")).IsEqualTo(PropertyValue.FromString("a reason"));
        await Assert.That(fixture.GetProperty(message, "DeadLetterErrorDescription")).IsEqualTo(PropertyValue.FromString("a description"));
    }

    [Test]
    public async Task Ten_abandons_dead_letter_the_message_with_a_count_of_ten()
    {
        var fixture = new EntityFixture(maxDeliveryCount: 10);
        var message = TestMessages.CreateText();
        fixture.Send(message);

        for (var count = 0; count < 10; count++)
        {
            var delivery = fixture.Lock().Single();
            await Assert.That(delivery.DeliveryCount).IsEqualTo(count);
            await Assert.That(fixture.Settle(delivery, SettlementKind.Abandon)).IsEqualTo(BrokerErrorCode.None);
        }

        await Assert.That(fixture.Peek()).IsEmpty();
        var dead = fixture.Lock(entity: fixture.DeadLetterQueue).Single();
        await Assert.That(dead.DeliveryCount).IsEqualTo(10);
        await Assert.That(dead.Message.Bytes).IsEqualTo(message.Bytes);
        await Assert.That(fixture.GetProperty(dead.Message, "DeadLetterErrorDescription"))
            .IsEqualTo(PropertyValue.FromString("Message could not be consumed after 10 delivery attempts."));
    }

    [Test]
    public async Task Renewal_gives_a_later_end_and_an_empty_token_is_lost()
    {
        var fixture = new EntityFixture();
        fixture.Send("hello world");
        var delivery = fixture.Lock().Single();
        fixture.Clock.Advance(TimeSpan.FromSeconds(2));

        var renewed = fixture.Entity.RenewLock(delivery.LockToken);

        await Assert.That(renewed.Value).IsEqualTo(delivery.LockedUntil.AddSeconds(2));
        await Assert.That(fixture.Entity.RenewLock(Guid.Empty).Error.Code).IsEqualTo(BrokerErrorCode.MessageLockLost);
    }

    [Test]
    public async Task Complete_and_renew_fail_after_the_lock_ended_and_the_next_delivery_has_a_higher_count()
    {
        var fixture = new EntityFixture();
        fixture.Send("hello");
        var delivery = fixture.Lock().Single();
        fixture.Clock.Advance(EntityFixture.LockDuration + TimeSpan.FromSeconds(1));

        await Assert.That(fixture.Settle(delivery, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.MessageLockLost);
        await Assert.That(fixture.Entity.RenewLock(delivery.LockToken).Error.Code).IsEqualTo(BrokerErrorCode.MessageLockLost);

        var again = fixture.Lock().Single();
        await Assert.That(again.DeliveryCount).IsEqualTo(1);
        await Assert.That(fixture.Settle(again, SettlementKind.Complete)).IsEqualTo(BrokerErrorCode.None);
    }

    [Test]
    public async Task Release_does_not_change_the_delivery_count()
    {
        var fixture = new EntityFixture();
        fixture.SendMany(5);

        foreach (var delivery in fixture.Lock(max: 5))
        {
            fixture.Settle(delivery, SettlementKind.Release);
        }

        var again = fixture.Lock(max: 5);
        await Assert.That(again.Numbers()).IsEquivalentTo(DeliveryExtensions.Range(1, 5), CollectionOrdering.Matching);
        await Assert.That(again.All(delivery => delivery.DeliveryCount == 0)).IsTrue();
    }

    [Test]
    [Arguments(SettlementKind.Abandon)]
    [Arguments(SettlementKind.DeadLetter)]
    public async Task Custom_property_is_visible_afterwards(SettlementKind kind)
    {
        var fixture = new EntityFixture();
        var kept = PropertyValue.FromString("kept");
        fixture.Send(fixture.Properties.SetProperties(
            TestMessages.CreateText(), new FakeMessagePropertyReader(new Dictionary<string, PropertyValue> { ["existing"] = kept })));
        var custom = PropertyValue.FromString("hello, setting this custom property");

        fixture.Settle(fixture.Lock().Single(), new Settlement(kind) { PropertiesToModify = [new("customProperty", false, false, custom)] });

        var entity = kind == SettlementKind.Abandon ? fixture.Entity : fixture.DeadLetterQueue;
        await Assert.That(fixture.GetProperty(entity.PeekOne().Message, "customProperty")).IsEqualTo(custom);
        var delivery = fixture.Lock(entity: entity).Single();
        await Assert.That(fixture.GetProperty(delivery.Message, "customProperty")).IsEqualTo(custom);
        await Assert.That(fixture.GetProperty(delivery.Message, "existing")).IsEqualTo(kept);
    }
}

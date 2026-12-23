using System.Diagnostics.Metrics;
using System.Globalization;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Azure.Protocol.Tests;

/// <summary>The names and tags of the message counters.</summary>
public class MessageMetricsTests
{
    [Test]
    [Arguments("queue", "queue")]
    [Arguments("queue/$DeadLetterQueue", "queue")]
    [Arguments("a/b/Subscriptions/c", "a/b/Subscriptions/c")]
    [Arguments("a/b/Subscriptions/c/$DeadLetterQueue", "a/b/Subscriptions/c")]
    [Arguments("queue/$Transfer/$DeadLetterQueue", "queue")]
    public async Task A_subqueue_has_the_name_of_its_entity(string path, string expected)
    {
        using var meter = new Meter("test");

        await Assert.That(new MessageMetrics(meter).GetEntityName(path)).IsEqualTo(expected);
    }

    [Test]
    public async Task Entities_after_the_first_1000_share_one_name()
    {
        using var meter = new Meter("test");
        using var recorder = new MeterRecorder(meter);
        var metrics = new MessageMetrics(meter);
        await Assert.That(metrics.GetEntityName("other")).IsEqualTo("other");
        for (var i = 1; i < MessageMetrics.MaxNamedEntities; i++)
        {
            var name = i.ToString(CultureInfo.InvariantCulture);
            await Assert.That(metrics.GetEntityName(name)).IsEqualTo(name);
        }

        metrics.Find("late-1").OnReceived(1);
        metrics.Find("late-2").OnReceived(2);
        metrics.Find("999").OnReceived(4);
        metrics.Find("other").OnReceived(8);

        await Assert.That(recorder.Counters).IsEqualTo(
            "route127.messages.received{entity=$other}=3\nroute127.messages.received{entity=999}=4\nroute127.messages.received{entity=other}=8");
    }

    [Test]
    public async Task Each_reason_and_outcome_has_its_tag()
    {
        using var meter = new Meter("test");
        using var recorder = new MeterRecorder(meter);
        var metrics = new MessageMetrics(meter);
        var entity = metrics.Find("queue");

        entity.OnRejected(BrokerErrorCode.ServerBusy, 1);
        entity.OnRejected(BrokerErrorCode.QuotaExceeded, 2);
        entity.OnRejected(BrokerErrorCode.EntityDisabled, 4);
        entity.OnRefused(MessageRefusal.Memory);
        entity.OnRefused(MessageRefusal.TooLarge);
        entity.OnRejected(BrokerErrorCode.NotSupported, 8);
        metrics.OnExpired("queue", 3);
        foreach (var kind in Enum.GetValues<SettlementKind>())
        {
            entity.OnSettled(kind, 1);
        }

        await Assert.That(recorder.Counters).IsEqualTo("""
            route127.messages.expired{entity=queue}=3
            route127.messages.rejected{entity=queue,reason=entity_full}=2
            route127.messages.rejected{entity=queue,reason=message_too_large}=1
            route127.messages.rejected{entity=queue,reason=not_supported}=8
            route127.messages.rejected{entity=queue,reason=other}=4
            route127.messages.rejected{entity=queue,reason=server_busy}=2
            route127.messages.settled{entity=queue,outcome=abandon}=1
            route127.messages.settled{entity=queue,outcome=complete}=1
            route127.messages.settled{entity=queue,outcome=deadletter}=1
            route127.messages.settled{entity=queue,outcome=defer}=1
            route127.messages.settled{entity=queue,outcome=release}=1
            """.ReplaceLineEndings("\n"));
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Counting_does_not_allocate(bool hasListener)
    {
        using var meter = new Meter("test");
        using var listener = new MeterListener();
        if (hasListener)
        {
            listener.InstrumentPublished = (instrument, self) =>
            {
                if (ReferenceEquals(instrument.Meter, meter))
                {
                    self.EnableMeasurementEvents(instrument);
                }
            };
            listener.SetMeasurementEventCallback<long>(static (_, _, _, _) => { });
            listener.Start();
        }

        var entity = new MessageMetrics(meter).Find("queue");

        await Assert.That(entity.CountsDeliveries).IsEqualTo(hasListener);
        await Assert.That(Allocations.Measure(() =>
        {
            entity.OnReceived(1);
            entity.OnDelivered(1);
            entity.OnSettled(SettlementKind.Complete, 1);
            entity.OnRejected(BrokerErrorCode.ServerBusy, 1);
        })).IsEqualTo(0);
    }
}

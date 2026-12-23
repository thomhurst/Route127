using System.Diagnostics.Metrics;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Protocol;

namespace Route127.Azure;

/// <summary>The meter of one server. The counters are in <see cref="MessageMetrics"/>, and the gauges are here.</summary>
/// <remarks>
/// Each server has a meter of its own, because several can run in one process. The tag <c>route127.broker.id</c> tells them apart.
/// The gauges take no broker lock.
/// </remarks>
internal sealed class ServerMetrics : IDisposable
{
    /// <summary>The name of every meter.</summary>
    internal const string MeterName = "Route127.Azure";

    /// <summary>Creates the meter with its counters.</summary>
    public ServerMetrics()
    {
        Meter = new Meter(new MeterOptions(MeterName)
        {
            Version = typeof(ServerMetrics).Assembly.GetName().Version?.ToString(3),
            Tags = [new("route127.broker.id", Guid.NewGuid().ToString("N"))],
        });
        Messages = new MessageMetrics(Meter);
    }

    /// <summary>The meter.</summary>
    public Meter Meter { get; }

    /// <summary>Counts the messages.</summary>
    public MessageMetrics Messages { get; }

    /// <summary>Adds the gauges. Called once, when everything that they read exists.</summary>
    public void AddGauges(Broker.Broker broker, AmqpConnectionHandler amqp)
    {
        Meter.CreateObservableGauge(
            "route127.connections.active", () => (long)amqp.ConnectionCount, "{connection}", "AMQP connections, also over WebSockets.");
        Meter.CreateObservableGauge(
            "route127.amqp_sessions.active", () => (long)amqp.SessionCount, "{session}", "Open AMQP sessions, which are not the sessions of messages.");
        Meter.CreateObservableGauge(
            "route127.links.active",
            () => new Measurement<long>[]
            {
                new(amqp.GetLinkCount(LinkDirection.Incoming), new KeyValuePair<string, object?>("role", "sender")),
                new(amqp.GetLinkCount(LinkDirection.Outgoing), new KeyValuePair<string, object?>("role", "receiver")),
            },
            "{link}", "Open AMQP links by the role of the client.");
        Meter.CreateObservableGauge(
            "route127.entity.messages", () => MeasureEntities(broker), "{message}", "Messages in queues, topics and subscriptions.");
        Meter.CreateObservableGauge(
            "route127.memory.used", () => broker.Memory.UsedInBytes, "By", "Memory that is held for clients.");
        Meter.CreateObservableGauge(
            "route127.memory.limit", () => broker.Memory.LimitInBytes, "By", "The most memory that can be held for clients.");
    }

    /// <summary>Removes the instruments from every listener.</summary>
    public void Dispose() => Meter.Dispose();

    private List<Measurement<long>> MeasureEntities(Broker.Broker broker)
    {
        var measurements = new List<Measurement<long>>();
        var others = default(EntityMessageCounts);
        var hasOthers = false;
        foreach (var counts in broker.GetMessageCounts())
        {
            // This also gives a new entity one of the limited names.
            var name = Messages.GetEntityName(counts.Path);
            if (name == MessageMetrics.OtherEntities)
            {
                hasOthers = true;
                others = new EntityMessageCounts(
                    name, others.Active + counts.Active, others.Scheduled + counts.Scheduled, others.Deferred + counts.Deferred,
                    others.DeadLetter + counts.DeadLetter);
                continue;
            }

            Add(measurements, name, counts);
        }

        if (hasOthers)
        {
            Add(measurements, MessageMetrics.OtherEntities, others);
        }

        return measurements;
    }

    private static void Add(List<Measurement<long>> measurements, string name, in EntityMessageCounts counts)
    {
        var entity = new KeyValuePair<string, object?>("entity", name);
        measurements.Add(new(counts.Active, entity, new("state", "active")));
        measurements.Add(new(counts.Scheduled, entity, new("state", "scheduled")));
        measurements.Add(new(counts.Deferred, entity, new("state", "deferred")));
        measurements.Add(new(counts.DeadLetter, entity, new("state", "deadletter")));
    }
}

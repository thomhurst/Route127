using Microsoft.Extensions.Time.Testing;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

/// <summary>An empty queue on a clock that the test controls, with short forms of the calls that most tests make.</summary>
internal sealed class EntityFixture
{
    public EntityFixture() => Entity = new MessageEntity(
        id: 1, "queue", EntityKind.Queue, new EntitySettings(EntityDefaults.Fill(new QueueDescription("queue"), maxMessageSizeInKilobytes: 256)),
        new BrokerClocks(Clock, new FakeTimeProvider()), EntityTimes.GetTicks(Clock));

    public FakeTimeProvider Clock { get; } = new(new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero));

    public MessageEntity Entity { get; }

    public long Send(string body = "body") => Send(TestMessages.CreateText(body));

    public long Send(EncodedMessage message)
    {
        var result = Entity.Enqueue(message, default);
        return result.Error.IsSuccess ? result.SequenceNumber : throw new InvalidOperationException(result.Error.ToString());
    }

    public void SendMany(int count)
    {
        var message = TestMessages.CreateText();
        for (var i = 0; i < count; i++)
        {
            Send(message);
        }
    }

    public IConsumer AddConsumer(IDeliverySink sink, uint credit = 0, ReceiveMode mode = ReceiveMode.ReceiveAndDelete)
    {
        var consumer = Entity.AddConsumer(sink, new ConsumerOptions(mode)).Value!;
        if (credit > 0)
        {
            consumer.UpdateCredit(credit, drain: false);
        }

        return consumer;
    }

    public OutgoingDelivery[] Peek(long from = 0, int max = 100)
    {
        var destination = new OutgoingDelivery[max];
        var result = Entity.Peek(from, sessionId: null, destination);
        return result.IsSuccess ? destination[..result.Value] : throw new InvalidOperationException(result.Error.ToString());
    }
}

internal static class DeliveryExtensions
{
    public static long[] Numbers(this IEnumerable<OutgoingDelivery> deliveries) => [.. deliveries.Select(delivery => delivery.SequenceNumber)];

    public static long[] Numbers(this RecordingDeliverySink sink) => sink.Deliveries.Numbers();

    /// <summary>The whole numbers from one to another, both included.</summary>
    public static long[] Range(long first, long last)
    {
        var numbers = new long[last - first + 1];
        for (var i = 0; i < numbers.Length; i++)
        {
            numbers[i] = first + i;
        }

        return numbers;
    }
}

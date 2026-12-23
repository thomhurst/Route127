using Route127.Amqp;

namespace Route127.Bench.Micro;

/// <summary>The message that the benchmarks use: a body of 1 KB, a message id, a content type and two application properties.</summary>
internal static class SampleMessage
{
    private const int BodyLength = 1_024;

    /// <summary>Returns the message as a client sends it.</summary>
    /// <param name="hasId">Whether the client set a message id.</param>
    /// <param name="wasReceived">Whether the client received the message before, so that it still has annotations of the broker.</param>
    public static byte[] Encode(bool hasId = true, bool wasReceived = false)
    {
        var buffer = new byte[BodyLength + 512];
        var writer = new AmqpWriter(buffer);

        if (wasReceived)
        {
            writer.WriteDescriptor(AmqpDescriptor.MessageAnnotations);
            var annotations = writer.BeginMap();
            writer.WriteSymbol("x-opt-partition-key");
            writer.WriteString("contoso");
            writer.WriteSymbol("x-opt-sequence-number");
            writer.WriteInt64(1_000);
            writer.WriteSymbol("x-opt-enqueued-time");
            writer.WriteTimestamp(1_767_225_600_000);
            writer.WriteSymbol("x-opt-locked-until");
            writer.WriteTimestamp(1_767_225_660_000);
            writer.EndMap(annotations, 4);
        }

        writer.WriteDescriptor(AmqpDescriptor.Properties);
        var properties = writer.BeginList();
        writer.WriteString(hasId ? "0f8fad5b-d9cb-469f-a165-70867728950e" : null);
        writer.WriteNull(); // user-id
        writer.WriteNull(); // to
        writer.WriteNull(); // subject
        writer.WriteNull(); // reply-to
        writer.WriteNull(); // correlation-id
        writer.WriteSymbol("application/json");
        writer.EndList(properties, 7);

        writer.WriteDescriptor(AmqpDescriptor.ApplicationProperties);
        var applicationProperties = writer.BeginMap();
        writer.WriteString("tenant");
        writer.WriteString("contoso");
        writer.WriteString("attempt");
        writer.WriteInt32(1);
        writer.EndMap(applicationProperties, 2);

        var body = new byte[BodyLength];
        new Random(127).NextBytes(body);
        writer.WriteDescriptor(AmqpDescriptor.Data);
        writer.WriteBinary(body);

        return buffer[..(int)writer.BytesWritten];
    }
}

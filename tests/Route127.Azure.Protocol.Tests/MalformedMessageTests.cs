using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class MalformedMessageTests
{
    private static readonly string[] SystemNames =
    [
        "MessageId", "CorrelationId", "To", "ReplyTo", "ContentType", "Label", "SessionId", "ReplyToSessionId", "TimeToLive",
        "PartitionKey", "ViaPartitionKey", "ScheduledEnqueueTimeUtc",
    ];

    private static readonly byte[] Valid = Join(
        Wire.Bytes("00 53 70 c0 0c 05 42 50 09 70 00 01 00 00 41 52 09"),
        Annotations(
            ("x-opt-partition-key", Text("session")), ("x-opt-via-partition-key", Text("pk")), ("x-opt-sequence-number", Number(1)),
            ("x-opt-scheduled-enqueue-time", "83 00 00 00 00 00 00 03 e8")),
        Properties((0, "98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff"), (3, Text("subject")), (5, "53 07"), (8, "83 00 00 00 00 00 00 03 e8"),
            (9, "83 00 00 00 00 00 00 00 01"), (10, Text("session"))),
        ApplicationProperties(
            ("a", "94 30 3e 00 00 00 00 00 00 00 00 00 00 00 00 00 0f"),
            ("b", "00 a3 16 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 74 69 6d 65 73 70 61 6e 55 2a"),
            ("c", "c0 03 01 a1 00"), ("d", "73 00 00 00 41")),
        Wire.Bytes(Data),
        Wire.Bytes(Footer));

    [Test]
    public async Task Every_truncated_message_is_handled()
    {
        for (var length = 0; length <= Valid.Length; length++)
        {
            Use(Valid.AsSpan(0, length));
        }

        await Assert.That(Use(Valid)).IsTrue();
    }

    // Nothing that the decoder accepts may fail later, because then the entity lock can be held.
    [Test]
    public async Task No_changed_byte_causes_an_exception()
    {
        var accepted = 0;
        var payload = Valid.ToArray();
        for (var i = 0; i < payload.Length; i++)
        {
            for (var value = 0; value <= byte.MaxValue; value++)
            {
                payload[i] = (byte)value;
                accepted += Use(payload) ? 1 : 0;
            }

            payload[i] = Valid[i];
        }

        await Assert.That(accepted).IsGreaterThan(payload.Length);
    }

    [Test]
    public async Task No_random_change_causes_an_exception()
    {
        const int Seed = 13;
        var random = new Random(Seed);
        var accepted = 0;
        for (var i = 0; i < 50_000; i++)
        {
            var payload = Valid.ToArray();
            for (var changes = random.Next(1, 5); changes > 0; changes--)
            {
                payload[random.Next(payload.Length)] = (byte)random.Next(256);
            }

            accepted += Use(payload) ? 1 : 0;
        }

        await Assert.That(accepted).IsGreaterThan(0);
    }

    [Test]
    public async Task Every_truncated_batch_is_handled()
    {
        var envelope = Join(Properties((0, Text("id"))), BatchEntry(Valid, hasLongSize: true), BatchEntry(Valid));
        var accepted = new List<int>();
        for (var length = 0; length <= envelope.Length; length++)
        {
            using var batch = BatchDecoder.TryDecode(envelope.AsSpan(0, length), out var decoded, out _) ? decoded : default;
            if (batch.Items.Length > 0)
            {
                accepted.Add(length);
            }
        }

        // An envelope that ends after its first message is complete.
        await Assert.That(accepted).IsEquivalentTo([envelope.Length - BatchEntry(Valid).Length, envelope.Length]);
    }

    [Test]
    public async Task No_changed_byte_of_a_batch_causes_an_exception()
    {
        var original = Join(BatchEntry(Valid), BatchEntry(Valid));
        var envelope = original.ToArray();
        var accepted = 0;
        for (var i = 0; i < envelope.Length; i++)
        {
            for (var value = 0; value <= byte.MaxValue; value++)
            {
                envelope[i] = (byte)value;
                if (BatchDecoder.TryDecode(envelope, out var batch, out _))
                {
                    accepted++;
                    batch.Dispose();
                }
            }

            envelope[i] = original[i];
        }

        await Assert.That(accepted).IsGreaterThan(envelope.Length);
    }

    /// <summary>Decodes a message and, when that succeeds, does everything with it that the broker can do.</summary>
    private static bool Use(ReadOnlySpan<byte> payload)
    {
        if (!MessageDecoder.TryDecode(payload, addMissingId: true, out var item, out _))
        {
            return false;
        }

        Read(item.Message);
        var delivery = new OutgoingDelivery { Message = item.Message, LockToken = Guid.NewGuid() };
        Write(delivery);
        Write(delivery with { ExpiresAt = DateTimeOffset.MaxValue });

        var changes = new[]
        {
            new PropertyChange("A", IsSystem: false, IsRemoval: false, PropertyValue.FromInt64(1)),
            new PropertyChange("b", IsSystem: false, IsRemoval: true, default),
        };
        Read(TestMessage.Rewrite(item.Message, changes));
        return true;
    }

    private static void Write(in OutgoingDelivery delivery)
    {
        MessageEncoder.WritePrefix(delivery, new byte[MessageEncoder.GetMaxPrefixLength(delivery)]);
        _ = MessageEncoder.GetPayload(delivery);
    }

    private static void Read(EncodedMessage message)
    {
        var reader = new MessagePropertyReaderFactory().Create(message);
        foreach (var name in SystemNames)
        {
            reader.TryGetSystem(name, out _);
        }

        foreach (var name in new[] { "a", "b", "c", "d" })
        {
            reader.TryGetUser(name, out _);
        }
    }
}

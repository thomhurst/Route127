using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Tests.Shared;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class MessageEncoderTests
{
    private static readonly Guid Token = new("00112233-4455-6677-8899-aabbccddeeff");
    private static readonly DateTimeOffset EnqueuedTime = DateTimeOffset.FromUnixTimeMilliseconds(0x0102);
    private static readonly DateTimeOffset LockedUntil = DateTimeOffset.FromUnixTimeMilliseconds(0x0304);

    [Test]
    public async Task The_tag_is_the_lock_token_in_the_byte_order_of_dotnet()
    {
        await Assert.That(GetTag(CreateDelivery(Decode()))).IsEqualTo("33 22 11 00 55 44 77 66 88 99 aa bb cc dd ee ff");
        await Assert.That(GetTag(CreateDelivery(Decode()))).IsEqualTo(Wire.Hex(Token.ToByteArray()));
    }

    [Test]
    public async Task A_delivery_without_a_lock_has_a_unique_tag()
    {
        var tags = Enumerable.Range(1, 1000)
            .Select(number => GetTag(CreateDelivery(Decode()) with { LockToken = Guid.Empty, SequenceNumber = number }))
            .ToList();

        await Assert.That(tags.Distinct().Count()).IsEqualTo(tags.Count);
        await Assert.That(Wire.Bytes(tags[0]).Length).IsEqualTo(16);
        await Assert.That(tags).DoesNotContain(Wire.Hex(Guid.Empty.ToByteArray()));
    }

    [Test]
    public async Task Each_annotation_has_its_exact_type()
    {
        var delivery = CreateDelivery(Decode()) with { SequenceNumber = 0x0102030405, EnqueuedSequenceNumber = 7 };

        // 81 and 55 are long, and 83 is timestamp.
        await Assert.That(GetAnnotations(delivery)).IsEqualTo(Join(
        [
            "x-opt-sequence-number=81 00 00 00 01 02 03 04 05",
            "x-opt-enqueue-sequence-number=55 07",
            "x-opt-enqueued-time=83 00 00 00 00 00 00 01 02",
            "x-opt-message-state=54 00",
            "x-opt-locked-until=83 00 00 00 00 00 00 03 04",
        ]));
    }

    // 54 is int.
    [Test]
    [Arguments(MessageState.Active, "54 00")]
    [Arguments(MessageState.Deferred, "54 01")]
    [Arguments(MessageState.Scheduled, "54 02")]
    public async Task The_state_is_always_written_as_an_int(MessageState state, string expected)
    {
        var delivery = CreateDelivery(Decode()) with { State = state };

        await Assert.That(GetAnnotations(delivery)).Contains($"x-opt-message-state={expected}");
        await Assert.That(GetAnnotations(delivery with { LockToken = Guid.Empty })).Contains($"x-opt-message-state={expected}");
    }

    [Test]
    [Arguments("orders", "a1 06 6f 72 64 65 72 73")]
    [Arguments("é", "a1 02 c3 a9")]
    [Arguments("", "a1 00")]
    public async Task The_dead_letter_source_is_a_string(string source, string expected)
    {
        var annotations = GetAnnotations(CreateDelivery(Decode()) with { DeadLetterSource = source });

        await Assert.That(annotations).EndsWith($";x-opt-deadletter-source={expected}");
    }

    [Test]
    public async Task Adds_no_more_than_the_reserved_number_of_annotations()
    {
        var annotations = GetAnnotations(CreateDelivery(Decode()) with { DeadLetterSource = "orders" });

        await Assert.That(annotations.Split(';').Length).IsEqualTo(MessageEncoder.MaxAddedAnnotations);
    }

    [Test]
    public async Task Values_of_a_sender_do_not_replace_those_of_the_broker()
    {
        var item = Decode(Annotations(
            ("x-opt-message-state", "54 02"), ("x-opt-deadletter-source", Text("other")), ("x-opt-partition-id", "60 00 01")));

        var annotations = GetAnnotations(CreateDelivery(item) with { DeadLetterSource = "orders" });

        await Assert.That(annotations).IsEqualTo(GetAnnotations(CreateDelivery(Decode()) with { DeadLetterSource = "orders" }));
        await Assert.That(annotations).DoesNotContain("x-opt-partition-id");
    }

    [Test]
    public async Task Annotations_that_belong_to_the_sender_keep_their_type_and_value()
    {
        var sent = new[]
        {
            ("x-opt-partition-key", Text("pk")), ("x-opt-via-partition-key", Text("via")),
            ("x-opt-scheduled-enqueue-time", "83 00 00 00 00 00 00 00 01"), ("x-opt-other", "60 00 01"),
        };

        var annotations = GetAnnotations(CreateDelivery(Decode(Annotations(sent))));

        await Assert.That(annotations).EndsWith(";" + Pairs(Annotations(sent)));
    }

    [Test]
    public async Task The_keys_of_annotations_are_symbols()
    {
        var types = new List<AmqpType>();
        CollectKeyTypes();

        await Assert.That(types.Count).IsEqualTo(6);
        await Assert.That(types.All(type => type == AmqpType.Symbol)).IsTrue();

        void CollectKeyTypes()
        {
            var map = new AmqpMapReader(SplitPrefix(CreateDelivery(Decode()) with { DeadLetterSource = "orders" }).Annotations);
            while (map.MoveNext())
            {
                types.Add(new AmqpReader(map.Key).PeekType());
            }
        }
    }

    [Test]
    public async Task Receive_and_delete_has_no_locked_until()
    {
        var annotations = GetAnnotations(CreateDelivery(Decode()) with { LockToken = Guid.Empty });

        await Assert.That(annotations.Split(';').Length).IsEqualTo(4);
        await Assert.That(annotations).DoesNotContain("x-opt-locked-until");
    }

    [Test]
    [Arguments(0, "43")]
    [Arguments(3, "52 03")]
    [Arguments(300, "70 00 00 01 2c")]
    public async Task The_header_is_always_present_with_the_delivery_count(int deliveryCount, string expected)
    {
        var header = SplitPrefix(CreateDelivery(Decode()) with { DeliveryCount = deliveryCount }).Header;

        await Assert.That(Wire.Hex(header)).EndsWith($"05 40 40 40 40 {expected}");
        await Assert.That(AmqpMessageHeader.Decode(header).DeliveryCount).IsEqualTo((uint)deliveryCount);
    }

    [Test]
    [Arguments("00 53 70 45", "40 40 40 40")]
    [Arguments("00 53 70 c0 02 01 41", "41 40 40 40")]
    [Arguments("00 53 70 c0 0c 05 42 50 09 70 00 01 00 00 41 52 09", "42 50 09 70 00 01 00 00 41")]
    public async Task The_other_header_fields_are_as_sent(string sent, string expected)
    {
        var header = SplitPrefix(CreateDelivery(Decode(Wire.Bytes(sent))) with { DeliveryCount = 2 }).Header;

        await Assert.That(Wire.Hex(header)).EndsWith($"05 {expected} 52 02");
    }

    [Test]
    public async Task Other_annotations_of_the_sender_follow_unchanged()
    {
        var sent = Annotations(("x-opt-partition-key", Text("pk")), ("x-opt-sequence-number", "41"), ("x-custom", "00 a3 01 74 54 05"));
        var annotations = GetAnnotations(CreateDelivery(Decode(sent)));

        // The value of the sequence number is that of the broker, and it is not repeated.
        await Assert.That(annotations.Split(';').Length).IsEqualTo(7);
        await Assert.That(annotations).StartsWith("x-opt-sequence-number=55 01;");
        await Assert.That(annotations).EndsWith($";x-opt-partition-key={Text("pk")};x-custom=00 a3 01 74 54 05");
    }

    [Test]
    public async Task The_payload_is_the_stored_bytes_from_the_properties_to_the_footer()
    {
        var rest = Join(
            Properties((0, "53 07")), ApplicationProperties(("a", "00 a3 01 74 54 05")), Wire.Bytes(Data), Wire.Bytes(Data), Wire.Bytes(Footer));
        var delivery = CreateDelivery(Decode(Wire.Bytes("00 53 70 c0 02 01 41"), Annotations(("x-custom", "41")), rest));

        await Assert.That(Wire.Hex(MessageEncoder.GetPayload(delivery).Span)).IsEqualTo(Wire.Hex(rest));
    }

    // The times of a message that expires make the encoder write the properties too.
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task The_delivery_annotations_of_the_sender_come_after_the_header(bool expires)
    {
        var deliveryAnnotations = DeliveryAnnotations(("x-null", "40"), ("x-custom", Text(new string('a', 300))));
        var rest = Join(Properties((0, Text("id"))), Wire.Bytes(Data));
        var delivery = CreateDelivery(Decode(deliveryAnnotations, Annotations(("x-custom", "41")), rest)) with
        {
            ExpiresAt = expires ? EnqueuedTime.AddMinutes(1) : null,
        };

        byte[] bytes = [.. WritePrefix(delivery), .. MessageEncoder.GetPayload(delivery).Span];

        var layout = SectionScanner.Scan(bytes);
        await Assert.That(Wire.Hex(layout.DeliveryAnnotations.Slice(bytes))).IsEqualTo(Wire.Hex(deliveryAnnotations));
        await Assert.That(layout.DeliveryAnnotations.Offset).IsEqualTo(layout.Header.Length);
        await Assert.That(layout.MessageAnnotations.Offset).IsEqualTo(layout.Header.Length + layout.DeliveryAnnotations.Length);
        await Assert.That(Wire.Hex(layout.Body.Slice(bytes))).IsEqualTo(Data);
        await Assert.That(ReadId(Decode(bytes).Message)).IsEqualTo("id");
    }

    [Test]
    public async Task A_delivery_can_be_decoded_and_sent_again()
    {
        var rest = Join(Properties((0, Text("id"))), Wire.Bytes(Data));
        var delivery = CreateDelivery(Decode(Annotations(("x-custom", "41")), rest));

        var item = Decode(WritePrefix(delivery), MessageEncoder.GetPayload(delivery).ToArray());

        var message = item.Message;
        await Assert.That(Pairs(message.GetSection(message.Sections.MessageAnnotations))).IsEqualTo("x-custom=41");
        await Assert.That(Wire.Hex(MessageEncoder.GetPayload(CreateDelivery(item)).Span)).IsEqualTo(Wire.Hex(rest));
    }

    [Test]
    [Arguments(0)]
    [Arguments(10)]
    [Arguments(500)]
    public async Task The_maximum_length_is_enough_for_the_largest_values(int textLength)
    {
        var item = textLength == 0
            ? Decode()
            : Decode(Wire.Bytes("00 53 70 c0 0a 04 41 50 09 70 ff ff ff ff 41"), Annotations(("x-custom", Text(new string('a', textLength)))));
        var delivery = CreateDelivery(item) with
        {
            SequenceNumber = long.MaxValue,
            EnqueuedSequenceNumber = long.MinValue,
            EnqueuedTime = DateTimeOffset.MaxValue,
            LockedUntil = DateTimeOffset.MaxValue,
            DeliveryCount = int.MaxValue,
            State = (MessageState)int.MaxValue,
            DeadLetterSource = new string('é', textLength),
        };

        // WritePrefix gives a buffer of exactly the maximum length.
        await Assert.That(GetAnnotations(delivery)).Contains("x-opt-locked-until=83 00 00 e6 77 d2 1f dc 00");
    }

    [Test]
    public async Task Encoding_does_not_allocate()
    {
        var delivery = CreateDelivery(Decode(
            Wire.Bytes("00 53 70 c0 04 02 41 50 07"), Annotations(("x-custom", Text(new string('a', 300)))), Wire.Bytes(Data))) with { DeadLetterSource = new string('é', 100) };
        var buffer = new byte[1024];
        await Assert.That(Allocations.Measure(() => Encode(delivery, buffer))).IsEqualTo(0);

        static void Encode(in OutgoingDelivery delivery, Span<byte> buffer)
        {
            MessageEncoder.WriteDeliveryTag(delivery, buffer);
            MessageEncoder.WriteDeliveryTag(delivery with { LockToken = Guid.Empty }, buffer);
            MessageEncoder.WritePrefix(delivery, buffer[..MessageEncoder.GetMaxPrefixLength(delivery)]);
            _ = MessageEncoder.GetPayload(delivery);
        }
    }

    private static OutgoingDelivery CreateDelivery(EnqueueItem item) => new()
    {
        Message = item.Message,
        LockToken = Token,
        LockedUntil = LockedUntil,
        SequenceNumber = 1,
        EnqueuedSequenceNumber = 1,
        EnqueuedTime = EnqueuedTime,
    };

    private static string GetTag(OutgoingDelivery delivery)
    {
        var tag = new byte[MessageEncoder.DeliveryTagLength];
        MessageEncoder.WriteDeliveryTag(delivery, tag);
        return Wire.Hex(tag);
    }

    private static byte[] WritePrefix(OutgoingDelivery delivery)
    {
        var buffer = new byte[MessageEncoder.GetMaxPrefixLength(delivery)];
        return buffer[..MessageEncoder.WritePrefix(delivery, buffer)];
    }

    private static (byte[] Header, byte[] Annotations) SplitPrefix(OutgoingDelivery delivery)
    {
        var prefix = WritePrefix(delivery);
        var layout = SectionScanner.Scan(prefix);
        return (layout.Header.Slice(prefix).ToArray(), layout.MessageAnnotations.Slice(prefix).ToArray());
    }

    private static string GetAnnotations(OutgoingDelivery delivery) => Pairs(SplitPrefix(delivery).Annotations);
}

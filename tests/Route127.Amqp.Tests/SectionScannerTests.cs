namespace Route127.Amqp.Tests;

public class SectionScannerTests
{
    private const string Header = "00 53 70 c0 02 01 41";
    private const string DeliveryAnnotations = "00 53 71 c1 05 02 a3 01 64 41";
    private const string MessageAnnotations = "00 53 72 c1 05 02 a3 01 6d 41";
    private const string Properties = "00 53 73 c0 04 01 a1 01 69";
    private const string ApplicationProperties = "00 53 74 c1 05 02 a1 01 70 41";
    private const string Data = "00 53 75 a0 02 01 02";
    private const string Sequence = "00 53 76 c0 02 01 41";
    private const string Value = "00 53 77 a1 01 76";
    private const string Footer = "00 53 78 c1 05 02 a3 01 66 41";

    [Test]
    public async Task Finds_every_section()
    {
        var message = Join(Header, DeliveryAnnotations, MessageAnnotations, Properties, ApplicationProperties, Data, Footer);
        var layout = SectionScanner.Scan(message);

        await Assert.That(Describe(message, layout)).IsEqualTo(
            $"H={Header};D={DeliveryAnnotations};M={MessageAnnotations};P={Properties};A={ApplicationProperties};B={Data};F={Footer}");
        await Assert.That(layout.BodyKind).IsEqualTo(AmqpBodyKind.Data);
        await Assert.That(layout.IsInOrder).IsTrue();
    }

    [Test]
    [Arguments(Data, AmqpBodyKind.Data)]
    [Arguments(Data + " " + Data + " " + Data, AmqpBodyKind.Data)]
    [Arguments(Sequence, AmqpBodyKind.Sequence)]
    [Arguments(Sequence + " " + Sequence, AmqpBodyKind.Sequence)]
    [Arguments(Value, AmqpBodyKind.Value)]
    [Arguments("00 53 77 40", AmqpBodyKind.Value)]
    [Arguments("00 53 77 00 a3 01 78 54 01", AmqpBodyKind.Value)]
    public async Task Finds_every_kind_of_body(string body, AmqpBodyKind kind)
    {
        var message = Join(Properties, body, Footer);
        var layout = SectionScanner.Scan(message);

        await Assert.That(Describe(message, layout)).IsEqualTo($"H=;D=;M=;P={Properties};A=;B={body};F={Footer}");
        await Assert.That(layout.BodyKind).IsEqualTo(kind);
        await Assert.That(layout.IsInOrder).IsTrue();
    }

    // The second case is the message of MessageWithoutBodyDecodePreservesMissingSectionTest in Azure/amqpnetlite.
    [Test]
    [Arguments("")]
    [Arguments("00 53 73 45")]
    [Arguments(Header)]
    [Arguments(Properties + " " + Footer)]
    public async Task Accepts_a_message_without_a_body(string hex)
    {
        var layout = SectionScanner.Scan(Wire.Bytes(hex));

        await Assert.That(layout.Body.IsEmpty).IsTrue();
        await Assert.That(layout.BodyKind).IsEqualTo(AmqpBodyKind.None);
        await Assert.That(layout.IsInOrder).IsTrue();
    }

    [Test]
    public async Task Accepts_delivery_annotations_at_the_end()
    {
        var message = Join(Header, MessageAnnotations, Properties, Data, DeliveryAnnotations);
        var layout = SectionScanner.Scan(message);

        await Assert.That(Describe(message, layout)).IsEqualTo(
            $"H={Header};D={DeliveryAnnotations};M={MessageAnnotations};P={Properties};A=;B={Data};F=");
        await Assert.That(layout.IsInOrder).IsTrue();
    }

    [Test]
    [Arguments(Properties + "|" + DeliveryAnnotations + "|" + Data)]
    [Arguments(Properties + "|" + Data + "|" + DeliveryAnnotations + "|" + Footer)]
    [Arguments(Data + "|" + Properties)]
    [Arguments(ApplicationProperties + "|" + Properties + "|" + Data)]
    [Arguments(Properties + "|" + Header + "|" + Data)]
    [Arguments(Footer + "|" + Data + "|" + ApplicationProperties + "|" + DeliveryAnnotations + "|" + Properties + "|" + MessageAnnotations + "|" + Header)]
    public async Task Copies_another_order_into_the_order_of_the_specification(string joinedSections)
    {
        var sections = joinedSections.Split('|');
        var message = Join(sections);
        var layout = SectionScanner.Scan(message);
        await Assert.That(layout.IsInOrder).IsFalse();

        var copy = new byte[message.Length];
        var copyLayout = SectionScanner.CopyInOrder(message, layout, copy);

        string[] order = [Header, DeliveryAnnotations, MessageAnnotations, Properties, ApplicationProperties, Data, Footer];
        await Assert.That(Wire.Hex(copy)).IsEqualTo(string.Join(' ', order.Where(sections.Contains)));
        await Assert.That(copyLayout).IsEqualTo(SectionScanner.Scan(copy));
        await Assert.That(Describe(copy, copyLayout)).IsEqualTo(Describe(message, layout));
    }

    [Test]
    public async Task Refuses_a_destination_that_is_too_short()
    {
        await Assert.That(() => SectionScanner.CopyInOrder(Wire.Bytes(Data), SectionScanner.Scan(Wire.Bytes(Data)), new byte[3]))
            .Throws<ArgumentException>();
    }

    [Test]
    [Arguments("amqp:header:list", 0x70, "45")]
    [Arguments("amqp:delivery-annotations:map", 0x71, "c1 01 00")]
    [Arguments("amqp:message-annotations:map", 0x72, "c1 01 00")]
    [Arguments("amqp:properties:list", 0x73, "45")]
    [Arguments("amqp:application-properties:map", 0x74, "c1 01 00")]
    [Arguments("amqp:data:binary", 0x75, "a0 00")]
    [Arguments("amqp:amqp-sequence:list", 0x76, "45")]
    [Arguments("amqp:amqp-value:*", 0x77, "40")]
    [Arguments("amqp:footer:map", 0x78, "c1 01 00")]
    public async Task Accepts_a_section_with_a_symbolic_or_long_descriptor(string symbol, int code, string value)
    {
        byte[] symbolic = [0x00, 0xa3, (byte)symbol.Length, .. System.Text.Encoding.ASCII.GetBytes(symbol), .. Wire.Bytes(value)];
        byte[] wide = [0x00, 0x80, 0, 0, 0, 0, 0, 0, 0, (byte)code, .. Wire.Bytes(value)];

        await Assert.That(AmqpDescriptor.Peek(symbolic).Code).IsEqualTo((ulong)code);
        await Assert.That(FindOnly(SectionScanner.Scan(symbolic)).Length).IsEqualTo(symbolic.Length);
        await Assert.That(FindOnly(SectionScanner.Scan(wide)).Length).IsEqualTo(wide.Length);
    }

    [Test]
    [Arguments(0)]
    [Arguments(1)]
    public async Task Refuses_to_copy_a_message_over_itself(int offset)
    {
        var message = Join(Data, Properties);
        var buffer = new byte[message.Length + offset];
        message.CopyTo(buffer, 0);

        await Assert.That(() => SectionScanner.CopyInOrder(
                buffer.AsSpan(0, message.Length),
                SectionScanner.Scan(message),
                buffer.AsSpan(offset)))
            .Throws<ArgumentException>();
        await Assert.That(Wire.Hex(buffer.AsSpan(0, message.Length))).IsEqualTo(Wire.Hex(message));
    }

    [Test]
    [Arguments(Header + " " + Header)] // repeated sections
    [Arguments(DeliveryAnnotations + " " + DeliveryAnnotations)]
    [Arguments(MessageAnnotations + " " + MessageAnnotations)]
    [Arguments(Properties + " " + Properties)]
    [Arguments(ApplicationProperties + " " + ApplicationProperties)]
    [Arguments(Footer + " " + Footer)]
    [Arguments(Value + " " + Value)]
    [Arguments(Data + " " + Sequence)] // mixed bodies
    [Arguments(Sequence + " " + Data)]
    [Arguments(Data + " " + Value)]
    [Arguments(Value + " " + Data)]
    [Arguments(Data + " " + DeliveryAnnotations + " " + Data)] // interrupted bodies
    [Arguments(Data + " " + Footer + " " + Data)]
    [Arguments("00 53 79 45")] // unknown descriptors
    [Arguments("00 53 24 45")]
    [Arguments("00 a3 01 78 45")]
    [Arguments("a0 02 01 02")] // no descriptor
    [Arguments("40")]
    [Arguments("00 40 45")] // a descriptor of another type
    [Arguments("00 53 70 c1 01 00")] // sections of another type
    [Arguments("00 53 72 45")]
    [Arguments("00 53 73 40")]
    [Arguments("00 53 74 45")]
    [Arguments("00 53 75 a1 00")]
    [Arguments("00 53 76 a0 00")]
    [Arguments("00 53 78 45")]
    [Arguments("00 53 75 a0 03 01 02")] // sizes that leave the message
    [Arguments("00 53 75 b0 ff ff ff ff 01")]
    [Arguments("00 53 74 d1 7f ff ff ff 00 00 00 00")]
    public async Task Refuses_an_invalid_message(string hex)
    {
        await Assert.That(() => SectionScanner.Scan(Wire.Bytes(hex))).Throws<AmqpDecodeException>();
    }

    [Test]
    public async Task Refuses_a_message_that_is_cut_inside_a_section()
    {
        string[] sections = [Header, DeliveryAnnotations, MessageAnnotations, Properties, ApplicationProperties, Data, Data, Footer];
        var message = Join(sections);
        var boundaries = new HashSet<int> { 0 };
        foreach (var section in sections)
        {
            boundaries.Add(boundaries.Max() + Wire.Bytes(section).Length);
        }

        for (var length = 0; length <= message.Length; length++)
        {
            // A cut between two sections leaves a valid message.
            if (boundaries.Contains(length))
            {
                await Assert.That(SectionScanner.Scan(message.AsSpan(0, length)).IsInOrder).IsTrue();
            }
            else
            {
                await Assert.That(() => SectionScanner.Scan(message.AsSpan(0, length))).Throws<AmqpDecodeException>();
            }
        }
    }

    [Test]
    public async Task Finds_a_value_in_a_section()
    {
        var message = Join(MessageAnnotations, Properties, Data);
        var layout = SectionScanner.Scan(message);
        var found = AmqpMapReader.TryFind(layout.MessageAnnotations.Slice(message), "m"u8, out var value) && new AmqpReader(value).ReadBoolean();

        var section = new AmqpReader(layout.Properties.Slice(message));
        section.ReadDescriptor();
        var messageId = section.ReadList(out _).ReadString();

        await Assert.That(found).IsTrue();
        await Assert.That(messageId).IsEqualTo("i");
    }

    private static byte[] Join(params string[] sections) => Wire.Bytes(string.Join(' ', sections));

    private static AmqpSectionRange FindOnly(AmqpMessageLayout layout) =>
        new[]
        {
            layout.Header, layout.DeliveryAnnotations, layout.MessageAnnotations, layout.Properties, layout.ApplicationProperties,
            layout.Body, layout.Footer,
        }.Single(range => !range.IsEmpty);

    private static string Describe(byte[] message, AmqpMessageLayout layout)
    {
        return $"H={Hex(layout.Header)};D={Hex(layout.DeliveryAnnotations)};M={Hex(layout.MessageAnnotations)};"
            + $"P={Hex(layout.Properties)};A={Hex(layout.ApplicationProperties)};B={Hex(layout.Body)};F={Hex(layout.Footer)}";

        string Hex(AmqpSectionRange range) => Wire.Hex(range.Slice(message));
    }
}

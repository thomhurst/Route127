using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class SystemPropertyRewriteTests
{
    // Durable, priority 7, ttl 5, first acquirer and a delivery count, each in a form that the writer would not choose.
    private const string Header = "00 80 00 00 00 00 00 00 00 70 d0 00 00 00 14 00 00 00 05 56 01 50 07 70 00 00 00 05 56 00 70 00 00 00 03";

    private static readonly DateTimeOffset Time = new(2030, 1, 2, 3, 4, 5, TimeSpan.Zero);

    private static readonly (int Field, string Value)[] AllFields =
    [
        (0, "80 00 00 00 00 00 00 00 07"), (1, "a0 01 01"), (2, Text("to")), (3, Text("subject")), (4, Text("reply")), (5, Text("correlation")),
        (6, "a3 04 74 79 70 65"), (7, "a3 04 67 7a 69 70"), (8, "83 00 00 00 00 00 00 00 01"), (9, "83 00 00 00 00 00 00 00 02"),
        (10, Text("session")), (11, "70 00 00 00 05"), (12, Text("replysession")),
    ];

    private readonly MessageRewriter _rewriter = new();

    public static IEnumerable<(string Name, int Field)> Fields() =>
    [
        ("MessageId", 0), ("To", 2), ("Label", 3), ("Subject", 3), ("ReplyTo", 4), ("CorrelationId", 5), ("ContentType", 6),
        ("SessionId", 10), ("ReplyToSessionId", 12),
    ];

    [Test]
    [MethodDataSource(nameof(Fields))]
    public async Task Changes_one_field_of_the_properties(string name, int field)
    {
        var expected = field == 6 ? "a3 03 6e 65 77" : Text("new");
        var original = Full(Properties(AllFields));

        var changed = _rewriter.Apply(original, [Set(name, PropertyValue.FromString("new"))]);
        var cleared = _rewriter.Apply(original, [Set(name, default)]);
        var removed = _rewriter.Apply(original, [new PropertyChange(name, IsSystem: true, IsRemoval: true, default)]);

        await AssertSame(changed, Full(Properties(With(field, expected))));
        await Assert.That(Read(changed, name)).IsEqualTo(PropertyValue.FromString("new"));
        await AssertSame(cleared, Full(Properties(With(field, "40"))));
        await Assert.That(Read(cleared, name)).IsNull();
        await AssertSame(removed, cleared);

        static (int Field, string Value)[] With(int changedField, string value) =>
            [.. AllFields.Select(item => item.Field == changedField ? (changedField, value) : item)];
    }

    [Test]
    [MethodDataSource(nameof(Fields))]
    public async Task Creates_the_properties_when_the_message_has_none(string name, int field)
    {
        var original = Full([]);

        var changed = _rewriter.Apply(original, [Set(name, PropertyValue.FromString("new"))]);

        await Assert.That(Read(changed, name)).IsEqualTo(PropertyValue.FromString("new"));
        await Assert.That(CountFields(changed.GetSection(changed.Sections.Properties))).IsEqualTo(field + 1);
        await AssertSame(WithoutProperties(changed), original);
        await AssertSame(_rewriter.Apply(original, [Set(name, default)]), original);

        static EncodedMessage WithoutProperties(EncodedMessage message) => Decode(
            message.GetSection(message.Sections.Header).ToArray(),
            message.GetSection(message.Sections.MessageAnnotations).ToArray(),
            message.GetSection(message.Sections.ApplicationProperties).ToArray(),
            message.GetSection(message.Sections.Body).ToArray(),
            message.GetSection(message.Sections.Footer).ToArray()).Message;
    }

    [Test]
    public async Task Extends_properties_that_leave_out_their_last_fields()
    {
        var message = Decode(Wire.Bytes("00 53 73 c0 04 01 a1 01 61"), Wire.Bytes(Data)).Message;

        var result = _rewriter.Apply(message, [Set("Label", PropertyValue.FromString("b"))]);

        await Assert.That(Wire.Hex(result.Bytes.Span)).IsEqualTo($"00 53 73 c0 09 04 a1 01 61 40 40 a1 01 62 {Data}");
    }

    [Test]
    [Arguments(1L, "52 01")]
    [Arguments(300L, "70 00 00 01 2c")]
    [Arguments(4294967295L, "70 ff ff ff ff")]
    public async Task Changes_the_time_to_live(long milliseconds, string encoded)
    {
        var value = PropertyValue.FromTimeSpan(TimeSpan.FromMilliseconds(milliseconds));
        var original = Full(Properties());

        var changed = _rewriter.Apply(original, [Set("TimeToLive", value)]);
        var created = _rewriter.Apply(Decode(Wire.Bytes(Data)).Message, [Set("TimeToLive", value)]);

        // The other fields of the header keep their encoded form.
        await Assert.That(Fields(changed.GetSection(changed.Sections.Header))).IsEqualTo($"56 01;50 07;{encoded};56 00;70 00 00 00 03");
        await Assert.That(Read(changed, "TimeToLive")).IsEqualTo(value);
        await AssertSameRest(changed, original);
        await Assert.That(Fields(created.GetSection(created.Sections.Header))).IsEqualTo($"40;40;{encoded}");
        await Assert.That(Read(created, "TimeToLive")).IsEqualTo(value);

        static async Task AssertSameRest(EncodedMessage actual, EncodedMessage expected) =>
            await Assert.That(Wire.Hex(actual.Bytes.Span[actual.Sections.Header.Length..]))
                .IsEqualTo(Wire.Hex(expected.Bytes.Span[expected.Sections.Header.Length..]));
    }

    [Test]
    public async Task Clears_the_time_to_live()
    {
        var changed = _rewriter.Apply(Full(Properties()), [Set("TimeToLive", default)]);
        var without = Decode(Wire.Bytes(Data)).Message;

        await Assert.That(Fields(changed.GetSection(changed.Sections.Header))).IsEqualTo("56 01;50 07;40;56 00;70 00 00 00 03");
        await Assert.That(Read(changed, "TimeToLive")).IsNull();
        await AssertSame(_rewriter.Apply(without, [Set("TimeToLive", default)]), without);
    }

    public static IEnumerable<(string Name, string Key, PropertyValue Value, string Encoded)> AnnotationCases() =>
    [
        ("PartitionKey", "x-opt-partition-key", PropertyValue.FromString("new"), Text("new")),
        ("ScheduledEnqueueTimeUtc", "x-opt-scheduled-enqueue-time", PropertyValue.FromDateTime(Time),
            Wire.Write((ref AmqpWriter writer) => writer.WriteTimestamp(Time.ToUnixTimeMilliseconds()))),
    ];

    [Test]
    [MethodDataSource(nameof(AnnotationCases))]
    public async Task Changes_an_annotation(string name, string key, PropertyValue value, string encoded)
    {
        // The first value has a form that the writer would not choose.
        var original = Decode(Annotations(("a", "80 00 00 00 00 00 00 00 01"), (key, "40"), ("b", "41")), Wire.Bytes(Data)).Message;
        var none = Decode(Wire.Bytes(Data)).Message;

        var changed = _rewriter.Apply(original, [Set(name, value)]);
        var cleared = _rewriter.Apply(changed, [Set(name, default)]);
        var created = _rewriter.Apply(none, [Set(name, value)]);

        await AssertSame(changed, Decode(Annotations(("a", "80 00 00 00 00 00 00 00 01"), ("b", "41"), (key, encoded)), Wire.Bytes(Data)).Message);
        await Assert.That(Read(changed, name)).IsEqualTo(value);
        await AssertSame(cleared, Decode(Annotations(("a", "80 00 00 00 00 00 00 00 01"), ("b", "41")), Wire.Bytes(Data)).Message);
        await Assert.That(Read(cleared, name)).IsNull();
        await AssertSame(created, Decode(Annotations((key, encoded)), Wire.Bytes(Data)).Message);

        // The section goes with its last annotation.
        await AssertSame(_rewriter.Apply(created, [Set(name, default)]), none);
        await AssertSame(_rewriter.Apply(none, [Set(name, default)]), none);
    }

    [Test]
    public async Task Changes_every_section_at_once_and_the_last_change_of_a_property_wins()
    {
        var original = Decode(ApplicationProperties(("a", Number(1))), Wire.Bytes(Data), Wire.Bytes(Footer)).Message;

        var result = _rewriter.Apply(
            original,
            [
                Set("Label", PropertyValue.FromString("first")),
                new PropertyChange("b", IsSystem: false, IsRemoval: false, PropertyValue.FromInt64(2)),
                Set("TimeToLive", PropertyValue.FromTimeSpan(TimeSpan.FromMilliseconds(5))),
                Set("PartitionKey", PropertyValue.FromString("p")),
                Set("subject", PropertyValue.FromString("last")),
            ]);

        await AssertSame(result, Decode(
            Wire.Bytes("00 53 70 c0 05 03 40 40 52 05"),
            Annotations(("x-opt-partition-key", Text("p"))),
            Wire.Bytes($"00 53 73 c0 0a 04 40 40 40 {Text("last")}"),
            ApplicationProperties(("a", Number(1)), ("b", Number(2))),
            Wire.Bytes(Data),
            Wire.Bytes(Footer)).Message);
        await Assert.That(original.Sections.Header.Length).IsEqualTo(0);
    }

    [Test]
    public async Task Adds_no_more_than_the_reserved_number_of_annotations()
    {
        var changes = AnnotationCases().Select(item => Set(item.Name, item.Value)).ToArray();

        var result = _rewriter.Apply(Decode().Message, changes);

        await Assert.That(new AmqpMapReader(result.GetSection(result.Sections.MessageAnnotations)).Count)
            .IsEqualTo(MessageRewriter.MaxAddedAnnotations);
    }

    public static IEnumerable<(string Name, PropertyValue Value)> Invalid() =>
    [
        ("DeliveryCount", default),
        ("Colour", PropertyValue.FromString("a")),
        ("Label", PropertyValue.FromInt64(1)),
        ("PartitionKey", PropertyValue.FromInt64(1)),
        ("ContentType", PropertyValue.FromString("é")),
        ("TimeToLive", PropertyValue.FromString("00:01:00")),
        ("TimeToLive", PropertyValue.FromTimeSpan(TimeSpan.FromTicks(-1))),
        ("TimeToLive", PropertyValue.FromTimeSpan(TimeSpan.Zero)),
        ("TimeToLive", PropertyValue.FromTimeSpan(TimeSpan.FromTicks(TimeSpan.TicksPerMillisecond - 1))),
        ("TimeToLive", PropertyValue.FromTimeSpan(TimeSpan.FromMilliseconds(4294967296))),
        ("ScheduledEnqueueTimeUtc", PropertyValue.FromTimeSpan(TimeSpan.Zero)),
    ];

    [Test]
    [MethodDataSource(nameof(Invalid))]
    public async Task Refuses_a_change_that_it_cannot_write(string name, PropertyValue value)
    {
        await Assert.That(() => _rewriter.Apply(Decode().Message, [Set(name, value)])).Throws<ArgumentException>();
    }

    private static EncodedMessage Full(byte[] properties) => Decode(
        Wire.Bytes(Header),
        Annotations(("x-custom", "80 00 00 00 00 00 00 00 01")),
        properties,
        ApplicationProperties(("a", "80 00 00 00 00 00 00 00 01")),
        Wire.Bytes(Data),
        Wire.Bytes(Footer)).Message;

    private static PropertyChange Set(string name, PropertyValue value) => new(name, IsSystem: true, IsRemoval: false, value);

    private static PropertyValue? Read(EncodedMessage message, string name) =>
        new MessagePropertyReaderFactory().Create(message).TryGetSystem(name, out var value) ? value : null;

    private static int CountFields(ReadOnlySpan<byte> section)
    {
        var reader = new AmqpReader(section);
        reader.ReadDescriptor();
        reader.ReadList(out var count);

        return count;
    }

    private static string Fields(ReadOnlySpan<byte> section)
    {
        var reader = new AmqpReader(section);
        reader.ReadDescriptor();
        var fields = reader.ReadList(out _);
        var result = new List<string>();
        while (!fields.AtEnd)
        {
            result.Add(Wire.Hex(fields.ReadEncodedValue()));
        }

        return Join(result);
    }

    private static async Task AssertSame(EncodedMessage actual, EncodedMessage expected)
    {
        await Assert.That(Wire.Hex(actual.Bytes.Span)).IsEqualTo(Wire.Hex(expected.Bytes.Span));
        await Assert.That(actual.Sections).IsEqualTo(expected.Sections);
        await Assert.That(HasNoGaps(actual)).IsTrue();
    }
}

using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Tests.Shared;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class MessagePropertyReaderTests
{
    [Test]
    [Arguments("MessageId", 0)]
    [Arguments("To", 2)]
    [Arguments("Subject", 3)]
    [Arguments("Label", 3)]
    [Arguments("ReplyTo", 4)]
    [Arguments("CorrelationId", 5)]
    [Arguments("ContentType", 6)]
    [Arguments("SessionId", 10)]
    [Arguments("ReplyToSessionId", 12)]
    public async Task Reads_a_field_of_the_properties(string name, int field)
    {
        var encoded = name == "ContentType" ? "a3 05 76 61 6c 75 65" : Text("value");
        var reader = CreateReader(Properties((field, encoded)));

        await Assert.That(GetSystem(reader, name)).IsEqualTo(PropertyValue.FromString("value"));
        await Assert.That(GetSystem(reader, name.ToUpperInvariant())).IsEqualTo(PropertyValue.FromString("value"));

        // Each field is absent when the others are set, when the section has only nulls, and when there is no section.
        var others = Enumerable.Range(0, 13).Where(i => i != field && i is not (1 or 8 or 9 or 11)).Select(i => (i, "a3 01 78"));
        await Assert.That(GetSystem(CreateReader(Properties([.. others])), name)).IsNull();
        await Assert.That(GetSystem(CreateReader(Properties()), name)).IsNull();
        await Assert.That(GetSystem(CreateReader(), name)).IsNull();
    }

    [Test]
    [Arguments("MessageId", 0)]
    [Arguments("CorrelationId", 5)]
    public async Task Gives_the_text_of_an_id_that_is_not_a_string(string name, int field)
    {
        await Assert.That(GetSystem(CreateReader(Properties((field, "53 07"))), name)).IsEqualTo(PropertyValue.FromString("7"));
        await Assert.That(GetSystem(CreateReader(Properties((field, "a0 01 ab"))), name)).IsEqualTo(PropertyValue.FromString("AB"));
    }

    [Test]
    public async Task Reads_the_time_to_live_from_the_header()
    {
        var reader = CreateReader(Wire.Bytes("00 53 70 c0 05 03 40 40 52 05"));

        await Assert.That(GetSystem(reader, "timetolive")).IsEqualTo(PropertyValue.FromTimeSpan(TimeSpan.FromMilliseconds(5)));
        await Assert.That(GetSystem(CreateReader(Wire.Bytes("00 53 70 45")), "TimeToLive")).IsNull();
        await Assert.That(GetSystem(CreateReader(), "TimeToLive")).IsNull();
    }

    [Test]
    public async Task Reads_annotations()
    {
        var reader = CreateReader(Annotations(
            ("x-opt-partition-key", Text("pk")), ("x-opt-via-partition-key", Text("via")),
            ("x-opt-scheduled-enqueue-time", "83 00 00 00 00 00 00 03 e8")));

        await Assert.That(GetSystem(reader, "partitionkey")).IsEqualTo(PropertyValue.FromString("pk"));
        await Assert.That(GetSystem(reader, "ViaPartitionKey")).IsEqualTo(PropertyValue.FromString("via"));
        await Assert.That(GetSystem(reader, "ScheduledEnqueueTimeUtc"))
            .IsEqualTo(PropertyValue.FromDateTime(DateTimeOffset.UnixEpoch.AddSeconds(1)));

        foreach (var name in new[] { "PartitionKey", "ViaPartitionKey", "ScheduledEnqueueTimeUtc" })
        {
            await Assert.That(GetSystem(CreateReader(), name)).IsNull();
            await Assert.That(GetSystem(CreateReader(Annotations(("x-opt-via-partition-key", "40"))), name)).IsNull();
        }
    }

    [Test]
    [Arguments("SequenceNumber")]
    [Arguments("sys.MessageId")]
    [Arguments("")]
    public async Task Does_not_know_other_names(string name)
    {
        await Assert.That(GetSystem(CreateReader(Properties((0, Text("id")))), name)).IsNull();
    }

    [Test]
    [Arguments("41", PropertyValueKind.Boolean, 1L)]
    [Arguments("56 00", PropertyValueKind.Boolean, 0L)]
    [Arguments("50 ff", PropertyValueKind.Int64, 255L)]
    [Arguments("60 ff ff", PropertyValueKind.Int64, 65535L)]
    [Arguments("70 ff ff ff ff", PropertyValueKind.Int64, 4294967295L)]
    [Arguments("80 7f ff ff ff ff ff ff ff", PropertyValueKind.Int64, long.MaxValue)]
    [Arguments("51 ff", PropertyValueKind.Int64, -1L)]
    [Arguments("61 ff fe", PropertyValueKind.Int64, -2L)]
    [Arguments("54 fd", PropertyValueKind.Int64, -3L)]
    [Arguments("71 80 00 00 00", PropertyValueKind.Int64, (long)int.MinValue)]
    [Arguments("81 80 00 00 00 00 00 00 00", PropertyValueKind.Int64, long.MinValue)]
    [Arguments("83 00 00 00 00 00 00 00 00", PropertyValueKind.DateTime, 621355968000000000L)]
    [Arguments("00 a3 16 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 74 69 6d 65 73 70 61 6e 55 2a", PropertyValueKind.TimeSpan, 42L)]
    [Arguments(
        "00 a3 1d 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 64 61 74 65 74 69 6d 65 2d 6f 66 66 73 65 74 55 2a",
        PropertyValueKind.DateTime, 42L)]
    public async Task Reads_a_value_without_a_reference(string encoded, PropertyValueKind kind, long bits)
    {
        await Assert.That(GetUser(encoded)).IsEqualTo(new PropertyValue { Kind = kind, Bits = bits });
    }

    [Test]
    [Arguments("72 3f c0 00 00", 1.5)]
    [Arguments("82 bf f8 00 00 00 00 00 00", -1.5)]
    [Arguments("74 32 80 00 0f", 15.0)]
    [Arguments("74 b2 00 00 0f", -1.5)]
    [Arguments("74 6c b8 96 7f", 9999999.0, DisplayName = "decimal32 with a large coefficient")]
    [Arguments("84 31 a0 00 00 00 00 00 0f", 1.5)]
    [Arguments("84 6c 73 86 f2 6f c0 ff ff", 9999999999999999.0, DisplayName = "decimal64 with a large coefficient")]
    [Arguments("94 30 3e 00 00 00 00 00 00 00 00 00 00 00 00 00 0f", 1.5)]
    [Arguments("94 b0 38 00 00 00 00 00 00 00 00 00 00 00 01 e2 40", -12.3456)]
    [Arguments("94 30 40 00 00 00 00 00 00 00 00 00 00 00 00 00 00", 0.0)]
    [Arguments("94 78 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00", double.PositiveInfinity)]
    [Arguments("94 f8 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00", double.NegativeInfinity)]
    [Arguments("94 7c 00 00 00 00 00 00 00 00 00 00 00 00 00 00 00", double.NaN)]
    public async Task Reads_floats_and_decimals_as_double(string encoded, double expected)
    {
        await Assert.That(GetUser(encoded)).IsEqualTo(PropertyValue.FromDouble(expected));
    }

    [Test]
    [Arguments("a1 01 78", PropertyValueKind.String, "x")]
    [Arguments("a3 01 78", PropertyValueKind.String, "x")]
    [Arguments("98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff", PropertyValueKind.Guid, "00112233-4455-6677-8899-aabbccddeeff")]
    [Arguments("00 a3 11 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 75 72 69 a1 03 61 3a 62", PropertyValueKind.Uri, "a:b")]
    public async Task Reads_text(string encoded, PropertyValueKind kind, string expected)
    {
        await Assert.That(GetUser(encoded)).IsEqualTo(new PropertyValue { Kind = kind, Reference = expected });
    }

    [Test]
    public async Task Reads_null_and_binary()
    {
        await Assert.That(GetUser("40")).IsEqualTo(default(PropertyValue));

        var binary = GetUser("a0 02 01 02")!.Value;
        await Assert.That(binary.Kind).IsEqualTo(PropertyValueKind.Binary);
        await Assert.That(Wire.Hex((byte[])binary.Reference!)).IsEqualTo("01 02");
    }

    [Test]
    [Arguments("73 00 00 00 41", DisplayName = "char")]
    [Arguments("80 80 00 00 00 00 00 00 00", DisplayName = "A ulong that is not a long")]
    [Arguments("c0 02 01 41", DisplayName = "list")]
    [Arguments("c1 03 02 41 42", DisplayName = "map")]
    [Arguments("e0 03 01 50 01", DisplayName = "array")]
    [Arguments("00 a3 01 78 54 01", DisplayName = "An unknown described type")]
    [Arguments("00 53 01 54 01", DisplayName = "A described type with a number")]
    [Arguments("00 41 54 01", DisplayName = "A described type with a reserved descriptor")]
    [Arguments("00 a3 16 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 74 69 6d 65 73 70 61 6e a1 00", DisplayName = "A duration that is text")]
    [Arguments(
        "00 a3 1d 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 64 61 74 65 74 69 6d 65 2d 6f 66 66 73 65 74 55 ff",
        DisplayName = "A time that is out of range")]
    public async Task Keeps_a_value_that_the_broker_does_not_understand_encoded(string encoded)
    {
        var value = GetUser(encoded)!.Value;

        await Assert.That(value.Kind).IsEqualTo(PropertyValueKind.Encoded);
        await Assert.That(Wire.Hex((byte[])value.Reference!)).IsEqualTo(encoded);
    }

    [Test]
    [Arguments("Color", "color")]
    [Arguments("größe", "GRÖSSE", false)]
    [Arguments("größe", "GRÖßE")]
    [Arguments("ключ", "КЛЮЧ")]
    [Arguments("😀a", "😀A")]
    [Arguments("abc", "abd", false)]
    [Arguments("abc", "ab", false)]
    [Arguments("", "")]
    public async Task Compares_names_without_regard_to_case(string sent, string asked, bool isFound = true)
    {
        var reader = CreateReader(ApplicationProperties((sent, "41")));

        await Assert.That(reader.TryGetUser(asked, out _)).IsEqualTo(isFound);
    }

    [Test]
    public async Task Compares_long_names()
    {
        var name = new string('é', 400);

        await Assert.That(CreateReader(ApplicationProperties((name, "41"))).TryGetUser(name.ToUpperInvariant(), out _)).IsTrue();
    }

    [Test]
    public async Task Finds_the_last_value_of_names_that_differ_only_in_case()
    {
        var reader = CreateReader(ApplicationProperties(("COLOR", Number(1)), ("color", Number(2))));

        foreach (var name in new[] { "COLOR", "color", "Color" })
        {
            await Assert.That(GetUser(reader, name)).IsEqualTo(PropertyValue.FromInt64(2));
        }
    }

    [Test]
    public async Task Does_not_find_a_missing_property()
    {
        await Assert.That(CreateReader().TryGetUser("a", out _)).IsFalse();
        await Assert.That(CreateReader(ApplicationProperties(("b", "41"))).TryGetUser("a", out _)).IsFalse();
    }

    [Test]
    public async Task Decodes_a_value_once()
    {
        var reader = CreateReader(Properties((0, Text("id"))), ApplicationProperties(("a", Text("text")), ("b", "a0 01 01")));

        await Assert.That(GetUser(reader, "a")!.Value.Reference).IsSameReferenceAs(GetUser(reader, "a")!.Value.Reference);
        await Assert.That(GetUser(reader, "b")!.Value.Reference).IsSameReferenceAs(GetUser(reader, "b")!.Value.Reference);
        await Assert.That(GetSystem(reader, "MessageId")!.Value.Reference).IsSameReferenceAs(GetSystem(reader, "MessageId")!.Value.Reference);
    }

    [Test]
    [Arguments(3)]
    [Arguments(MessagePropertyReader.MaxRemembered)]
    [Arguments(3 * MessagePropertyReader.MaxRemembered)]
    public async Task Gives_the_same_values_as_a_new_reader_in_any_order(int properties)
    {
        // Names that differ only in case, that are also system properties, and that are missing.
        string[] names = ["MessageId", "messageid", "To", "Label", "a", "A", "missing", .. Enumerable.Range(0, properties).Select(i => $"p{i}")];
        byte[][] sections =
        [
            Properties((0, Text("id")), (3, Text("subject"))),
            ApplicationProperties(
            [
                ("A", Text("upper")), ("a", Text("lower")), ("messageId", "40"),
                .. Enumerable.Range(0, properties).Select(i => ($"p{i}", i % 2 == 0 ? Text($"v{i}") : Number(i))),
            ]),
        ];
        var reader = CreateReader(sections);
        var random = new Random(248);
        var differences = new List<string>();
        for (var i = 0; i < 2_000; i++)
        {
            var name = names[random.Next(names.Length)];
            var isSystem = random.Next(2) == 0;
            var expected = isSystem ? GetSystem(CreateReader(sections), name) : GetUser(CreateReader(sections), name);
            var actual = isSystem ? GetSystem(reader, name) : GetUser(reader, name);
            if (actual != expected)
            {
                differences.Add($"{name}, {isSystem}: {actual} instead of {expected}");
            }
        }

        await Assert.That(differences).IsEmpty();
    }

    [Test]
    public async Task Allocates_nothing_until_a_value_needs_memory()
    {
        var reader = CreateReader(
            Annotations(("x-custom", "41")), Properties((0, Text("id"))), ApplicationProperties(("ключ", Text("a")), ("number", "54 05")));
        await Assert.That(Allocations.Measure(ReadAll)).IsEqualTo(0);

        void ReadAll()
        {
            reader.TryGetUser("Number", out _);
            reader.TryGetUser("нет!", out _);
            reader.TryGetSystem("CorrelationId", out _);
            reader.TryGetSystem("PartitionKey", out _);
            reader.TryGetSystem("TimeToLive", out _);
        }
    }

    private static IMessagePropertyReader CreateReader(params byte[][] sections) =>
        new MessagePropertyReaderFactory().Create(Decode(sections).Message);

    private static PropertyValue? GetSystem(IMessagePropertyReader reader, string name) =>
        reader.TryGetSystem(name, out var value) ? value : null;

    private static PropertyValue? GetUser(IMessagePropertyReader reader, string name) =>
        reader.TryGetUser(name, out var value) ? value : null;

    private static PropertyValue? GetUser(string encoded) => GetUser(CreateReader(ApplicationProperties(("name", encoded))), "name");
}

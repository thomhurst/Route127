using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class MessageRewriterTests
{
    private const string Header = "00 53 70 c0 02 01 41";

    /// <summary>One encoded value of every primitive AMQP type, and the described types of the SDKs.</summary>
    private static readonly string[] AllTypes =
    [
        "40", "41", "42", "56 01", "50 01", "60 00 01", "43", "52 01", "70 00 00 00 01", "44", "53 01", "80 00 00 00 00 00 00 00 01",
        "51 01", "61 00 01", "54 01", "71 00 00 00 01", "55 01", "81 00 00 00 00 00 00 00 01", "72 3f 80 00 00",
        "82 3f f0 00 00 00 00 00 00", "74 32 80 00 01", "84 31 c0 00 00 00 00 00 01",
        "94 30 40 00 00 00 00 00 00 00 00 00 00 00 00 00 01", "73 00 00 00 41", "83 00 00 00 00 00 00 00 01",
        "98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff", "a0 01 01", "b0 00 00 00 01 01", "a1 01 61", "b1 00 00 00 01 61",
        "a3 01 61", "b3 00 00 00 01 61",
        "00 a3 16 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 74 69 6d 65 73 70 61 6e 55 2a",
        "00 a3 11 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 75 72 69 a1 04 61 62 3a 63",
        "00 a3 1d 63 6f 6d 2e 6d 69 63 72 6f 73 6f 66 74 3a 64 61 74 65 74 69 6d 65 2d 6f 66 66 73 65 74 55 2a",
    ];

    private readonly MessageRewriter _rewriter = new();

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Changes_only_the_application_properties(bool hasApplicationProperties)
    {
        var annotations = Annotations(("x-custom", "41"));
        var properties = Properties((0, "53 07"));
        byte[] applicationProperties = hasApplicationProperties ? ApplicationProperties(("a", Number(1))) : [];
        var original = Decode(
            Wire.Bytes(Header), annotations, properties, applicationProperties, Wire.Bytes(Data), Wire.Bytes(Footer)).Message;
        var before = Wire.Hex(original.Bytes.Span);

        var result = _rewriter.Apply(original, [Set("b", PropertyValue.FromString("new"))]);

        var expected = hasApplicationProperties
            ? ApplicationProperties(("a", Number(1)), ("b", Text("new")))
            : ApplicationProperties(("b", Text("new")));
        await Assert.That(Wire.Hex(result.Bytes.Span)).IsEqualTo(Wire.Hex(Join(
            Wire.Bytes(Header), annotations, properties, expected, Wire.Bytes(Data), Wire.Bytes(Footer))));
        await Assert.That(Hex(result, result.Sections.Body)).IsEqualTo(Data);
        await Assert.That(Hex(result, result.Sections.Footer)).IsEqualTo(Footer);
        await Assert.That(HasNoGaps(result)).IsTrue();
        await Assert.That(Wire.Hex(original.Bytes.Span)).IsEqualTo(before);
    }

    [Test]
    public async Task Adds_a_section_to_an_empty_message()
    {
        var result = _rewriter.Apply(Decode().Message, [Set("a", default)]);

        await Assert.That(Wire.Hex(result.Bytes.Span)).IsEqualTo(Wire.Hex(ApplicationProperties(("a", "40"))));
    }

    [Test]
    public async Task Keeps_untouched_values_of_every_type_byte_for_byte()
    {
        var entries = AllTypes.Select((value, i) => ($"p{i}", value)).ToArray();

        var result = _rewriter.Apply(Decode(ApplicationProperties(entries)).Message, [Set("new", PropertyValue.FromInt64(1))]);

        await Assert.That(GetPairs(result)).IsEqualTo(Join([.. entries.Select(entry => $"{entry.Item1}={entry.value}"), "new=55 01"]));
    }

    [Test]
    public async Task Writes_an_encoded_value_of_every_type_byte_for_byte()
    {
        var changes = AllTypes.Select((value, i) => Set($"p{i}", PropertyValue.FromEncoded(Wire.Bytes(value)))).ToArray();

        var result = _rewriter.Apply(Decode().Message, changes);

        await Assert.That(GetPairs(result)).IsEqualTo(Join(AllTypes.Select((value, i) => $"p{i}={value}")));
    }

    public static IEnumerable<(PropertyValue Value, string Expected)> Kinds() =>
    [
        (default, "40"),
        (PropertyValue.FromString("é"), "a1 02 c3 a9"),
        (PropertyValue.FromBoolean(true), "41"),
        (PropertyValue.FromBoolean(false), "42"),
        (PropertyValue.FromInt32(300), "71 00 00 01 2c"),
        (PropertyValue.FromInt64(300), "81 00 00 00 00 00 00 01 2c"),
        (PropertyValue.FromDouble(1.5), "82 3f f8 00 00 00 00 00 00"),
        (PropertyValue.FromDateTime(DateTimeOffset.UnixEpoch.AddSeconds(1)), "83 00 00 00 00 00 00 03 e8"),
        (PropertyValue.FromTimeSpan(TimeSpan.FromTicks(42)), AllTypes[^3]),
        (PropertyValue.FromGuid(new Guid("00112233-4455-6677-8899-aabbccddeeff")), "98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff"),
        (PropertyValue.FromUri(new Uri("ab:c")), AllTypes[^2]),
        (PropertyValue.FromBinary([1, 2]), "a0 02 01 02"),
    ];

    [Test]
    [MethodDataSource(nameof(Kinds))]
    public async Task Writes_every_kind_with_its_type(PropertyValue value, string expected)
    {
        await Assert.That(GetPairs(_rewriter.Apply(Decode().Message, [Set("a", value)]))).IsEqualTo($"a={expected}");
    }

    [Test]
    public async Task Replaces_a_value_in_its_place_and_keeps_the_spelling_of_the_name()
    {
        var message = Decode(ApplicationProperties(("priority", Text("low")), ("b", Number(2)))).Message;

        var result = _rewriter.Apply(message, [Set("Priority", PropertyValue.FromString("high"))]);

        await Assert.That(GetPairs(result)).IsEqualTo($"priority={Text("high")};b={Number(2)}");
    }

    [Test]
    public async Task Applies_changes_in_order()
    {
        var message = Decode(ApplicationProperties(("a", Number(1)), ("b", Number(2)))).Message;

        var result = _rewriter.Apply(
            message,
            [Set("c", PropertyValue.FromInt64(3)), Remove("A"), Set("C", PropertyValue.FromInt64(4)), Set("a", PropertyValue.FromInt64(5)), Remove("missing")]);

        await Assert.That(GetPairs(result)).IsEqualTo($"b={Number(2)};c={Number(4)};a={Number(5)}");
    }

    [Test]
    public async Task Handles_names_that_differ_only_in_case()
    {
        var message = Decode(ApplicationProperties(("COLOR", Number(1)), ("color", Number(2)))).Message;

        var exact = _rewriter.Apply(message, [Set("color", PropertyValue.FromInt64(3))]);
        var first = _rewriter.Apply(message, [Set("Color", PropertyValue.FromInt64(3))]);
        var removed = _rewriter.Apply(message, [Remove("Color")]);

        await Assert.That(GetPairs(exact)).IsEqualTo($"COLOR={Number(1)};color={Number(3)}");
        await Assert.That(GetPairs(first)).IsEqualTo($"COLOR={Number(3)};color={Number(2)}");
        await Assert.That(removed.Bytes.Length).IsEqualTo(0);
    }

    [Test]
    public async Task Removes_the_section_with_its_last_property()
    {
        var message = Decode(Properties(), ApplicationProperties(("a", Number(1))), Wire.Bytes(Data)).Message;

        var result = _rewriter.Apply(message, [Remove("a")]);

        await Assert.That(Wire.Hex(result.Bytes.Span)).IsEqualTo($"{Wire.Hex(Properties())} {Data}");
        await Assert.That(HasNoGaps(result)).IsTrue();
    }

    [Test]
    public async Task Writes_a_large_section()
    {
        var text = new string('x', 100_000);

        var result = _rewriter.Apply(Decode(Wire.Bytes(Data)).Message, [Set("a", PropertyValue.FromString(text)), Set("b", PropertyValue.FromInt64(1))]);

        await Assert.That(GetPairs(result)).IsEqualTo($"a={Text(text)};b=55 01");
        await Assert.That(Hex(result, result.Sections.Body)).IsEqualTo(Data);
    }

    [Test]
    public async Task Returns_an_equal_message_without_changes()
    {
        var message = Decode(ApplicationProperties(("a", Number(1)))).Message;

        await Assert.That(Wire.Hex(_rewriter.Apply(message, []).Bytes.Span)).IsEqualTo(Wire.Hex(message.Bytes.Span));
    }

    [Test]
    public async Task Refuses_more_application_properties_than_a_map_can_hold()
    {
        var message = Decode(ManyPairs(AmqpDescriptor.ApplicationProperties, MessageLimits.MaxApplicationProperties)).Message;
        var room = MessageLimits.MaxPairs - MessageLimits.MaxApplicationProperties;
        var changes = Enumerable.Range(0, room + 1).Select(i => Set($"new{i}", PropertyValue.FromInt64(i))).ToArray();

        var full = _rewriter.Apply(message, changes[..room]);

        await Assert.That(Wire.Validate(full.GetSection(full.Sections.ApplicationProperties).ToArray())).IsNull();
        await Assert.That(() => _rewriter.Apply(message, changes)).Throws<ArgumentException>();
    }

    private static PropertyChange Set(string name, PropertyValue value) => new(name, IsSystem: false, IsRemoval: false, value);

    private static PropertyChange Remove(string name) => new(name, IsSystem: false, IsRemoval: true, default);

    private static string GetPairs(EncodedMessage message) => Pairs(message.GetSection(message.Sections.ApplicationProperties));
}

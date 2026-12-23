using System.Buffers;
using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class MessageDecoderTests
{
    private const string Header = "00 53 70 c0 04 02 41 50 07";
    private const string DeliveryAnnotation = "00 53 71 c1 05 02 a3 01 64 41";

    private static readonly string[] BrokerOwned =
    [
        "x-opt-sequence-number", "x-opt-enqueue-sequence-number", "x-opt-enqueued-time", "x-opt-locked-until",
        "x-opt-message-state", "x-opt-deadletter-source", "x-opt-partition-id",
    ];

    [Test]
    public async Task Copies_every_section()
    {
        var annotations = Annotations(("x-custom", "41"));
        var properties = Properties((0, Text("id")));
        var applicationProperties = ApplicationProperties(("color", Text("red")));

        var message = Decode(
            Wire.Bytes(Header), Wire.Bytes(DeliveryAnnotation), annotations, properties, applicationProperties,
            Wire.Bytes(Data), Wire.Bytes(Data), Wire.Bytes(Footer)).Message;

        await Assert.That(Hex(message, message.Sections.Header)).IsEqualTo(Header);
        await Assert.That(Hex(message, message.Sections.DeliveryAnnotations)).IsEqualTo(DeliveryAnnotation);
        await Assert.That(Hex(message, message.Sections.MessageAnnotations)).IsEqualTo(Wire.Hex(annotations));
        await Assert.That(Hex(message, message.Sections.Properties)).IsEqualTo(Wire.Hex(properties));
        await Assert.That(Hex(message, message.Sections.ApplicationProperties)).IsEqualTo(Wire.Hex(applicationProperties));
        await Assert.That(Hex(message, message.Sections.Body)).IsEqualTo($"{Data} {Data}");
        await Assert.That(Hex(message, message.Sections.Footer)).IsEqualTo(Footer);
        await Assert.That(HasNoGaps(message)).IsTrue();
    }

    [Test]
    public async Task Puts_the_sections_in_order()
    {
        var properties = Properties((0, Text("id")));

        // The Python SDK can put the delivery annotations last.
        var message = Decode(Wire.Bytes(Footer), Wire.Bytes(Data), properties, Wire.Bytes(Header), Wire.Bytes(DeliveryAnnotation)).Message;

        await Assert.That(Wire.Hex(message.Bytes.Span)).IsEqualTo($"{Header} {DeliveryAnnotation} {Wire.Hex(properties)} {Data} {Footer}");
        await Assert.That(HasNoGaps(message)).IsTrue();
    }

    [Test]
    [Arguments("00 53 78 c1 09 04 a1 01 66 41 a1 01 67 41", "00 53 78 c1 09 04 a3 01 66 41 a3 01 67 41", DisplayName = "Short strings")]
    [Arguments("00 53 78 c1 08 02 b1 00 00 00 01 66 41", "00 53 78 c1 08 02 b3 00 00 00 01 66 41", DisplayName = "Long string")]
    [Arguments("00 53 78 c1 07 02 a1 01 66 a1 01 67", "00 53 78 c1 07 02 a3 01 66 a1 01 67", DisplayName = "Value that is a string")]
    [Arguments("00 53 78 c1 04 02 53 01 41", "00 53 78 c1 04 02 53 01 41", DisplayName = "Number")]
    [Arguments("00 53 78 c1 06 02 a1 02 c3 a9 41", "00 53 78 c1 06 02 a1 02 c3 a9 41", DisplayName = "String that cannot be a symbol")]
    [Arguments("00 53 78 c1 08 04 a1 01 66 41 a1 05 67", "00 53 78 c1 08 04 a1 01 66 41 a1 05 67", DisplayName = "Invalid footer")]
    public async Task Turns_the_string_keys_of_the_footer_into_symbols(string sent, string expected)
    {
        var message = Decode(Wire.Bytes(Data), Wire.Bytes(sent)).Message;

        await Assert.That(Hex(message, message.Sections.Footer)).IsEqualTo(expected);
        await Assert.That(HasNoGaps(message)).IsTrue();
    }

    [Test]
    public async Task Does_not_refer_to_the_input()
    {
        var payload = Join(Properties((0, Text("id"))), Wire.Bytes(Data));
        var expected = Wire.Hex(payload);
        MessageDecoder.TryDecode(payload, addMissingId: false, out var item, out _);
        payload.AsSpan().Fill(0xff);

        await Assert.That(Wire.Hex(item.Message.Bytes.Span)).IsEqualTo(expected);
    }

    [Test]
    public async Task Accepts_a_message_without_sections()
    {
        var item = Decode();

        await Assert.That(item.Message.Bytes.Length).IsEqualTo(0);
        await Assert.That(item.Options).IsEqualTo(default);
    }

    [Test]
    public async Task Fills_the_send_options()
    {
        var item = Decode(
            Wire.Bytes("00 53 70 c0 05 03 40 40 52 05"),
            Annotations(("x-opt-partition-key", Text("session")), ("x-opt-scheduled-enqueue-time", "83 00 00 00 00 00 00 00 01")),
            Properties((0, Text("id")), (10, Text("session"))));

        await Assert.That(item.Options.MessageId).IsEqualTo("id");
        await Assert.That(item.Options.SessionId).IsEqualTo("session");
        await Assert.That(item.Options.PartitionKey).IsEqualTo("session");
        await Assert.That(item.Options.TimeToLive).IsEqualTo(TimeSpan.FromMilliseconds(5));
        await Assert.That(item.Options.ScheduledEnqueueTime).IsEqualTo(DateTimeOffset.UnixEpoch.AddMilliseconds(1));
    }

    [Test]
    public async Task Keeps_an_empty_id_apart_from_a_missing_one()
    {
        var item = Decode(Annotations(("x-opt-partition-key", "40")), Properties((0, Text("")), (10, Text(""))));

        await Assert.That(item.Options.MessageId).IsEqualTo("");
        await Assert.That(item.Options.SessionId).IsEqualTo("");
        await Assert.That(item.Options.PartitionKey).IsNull();
    }

    // The text forms are those of MessageId.ToString in Azure/azure-amqp.
    [Test]
    [Arguments("a1 02 69 64", "id")]
    [Arguments("a3 02 69 64", "id")]
    [Arguments("44", "0")]
    [Arguments("53 07", "7")]
    [Arguments("80 ff ff ff ff ff ff ff ff", "18446744073709551615")]
    [Arguments("98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff", "00112233-4455-6677-8899-aabbccddeeff")]
    [Arguments("a0 03 01 ab ff", "01ABFF")]
    [Arguments("40", null)]
    public async Task Gives_the_text_of_each_type_of_message_id(string encoded, string? expected)
    {
        var item = Decode(Properties((0, encoded)));

        await Assert.That(item.Options.MessageId).IsEqualTo(expected);

        // The stored id keeps its type.
        await Assert.That(Hex(item.Message, item.Message.Sections.Properties)).Contains(encoded);
    }

    [Test]
    public async Task Drops_the_annotations_that_the_broker_owns()
    {
        var kept = new[] { ("x-first", "41"), ("x-opt-partition-key", Text("pk")), ("x-opt-other", "54 05"), ("X-OPT-LOCKED-UNTIL", "42") };
        var sent = kept.Take(2).Concat(BrokerOwned.Select(name => (name, Number(1)))).Concat(kept.Skip(2)).ToArray();

        var item = Decode(Annotations(sent), Properties(), Wire.Bytes(Data));

        await Assert.That(Hex(item.Message, item.Message.Sections.MessageAnnotations)).IsEqualTo(Wire.Hex(Annotations(kept)));
        await Assert.That(item.Options.PartitionKey).IsEqualTo("pk");
        await Assert.That(HasNoGaps(item.Message)).IsTrue();
    }

    [Test]
    public async Task Drops_only_the_lock_token_from_the_delivery_annotations()
    {
        (string, string)[] kept = [("x-first", "40"), ("x-opt-other", Text("b"))];
        var lockToken = ("x-opt-lock-token", "98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff");

        var message = Decode(DeliveryAnnotations(kept[0], lockToken, kept[1]), Annotations(("x-custom", "41")), Wire.Bytes(Data)).Message;

        await Assert.That(Hex(message, message.Sections.DeliveryAnnotations)).IsEqualTo(Wire.Hex(DeliveryAnnotations(kept)));
        await Assert.That(Hex(message, message.Sections.MessageAnnotations)).IsEqualTo(Wire.Hex(Annotations(("x-custom", "41"))));
        await Assert.That(HasNoGaps(message)).IsTrue();
        await Assert.That(Wire.Hex(Decode(DeliveryAnnotations(lockToken), Wire.Bytes(Data)).Message.Bytes.Span)).IsEqualTo(Data);
    }

    [Test]
    public async Task Drops_a_broker_owned_annotation_whose_key_is_a_string()
    {
        // "x-opt-locked-until" as a string instead of a symbol.
        var section = Wire.Bytes(Wire.Hex(Annotations(("x-opt-locked-until", "41"))).Replace("a3 12", "a1 12", StringComparison.Ordinal));

        await Assert.That(Decode(section).Message.Bytes.Length).IsEqualTo(0);
    }

    [Test]
    public async Task Keeps_large_annotations_when_others_are_dropped()
    {
        var large = ("x-large", Text(new string('a', 1000)));

        var message = Decode(Annotations(("x-opt-sequence-number", Number(1)), large)).Message;

        await Assert.That(Wire.Hex(message.Bytes.Span)).IsEqualTo(Wire.Hex(Annotations(large)));
    }

    [Test]
    public async Task Removes_the_section_when_no_annotation_is_left()
    {
        var message = Decode(Annotations([.. BrokerOwned.Select(name => (name, "41"))]), Wire.Bytes(Data)).Message;

        await Assert.That(message.Sections.MessageAnnotations.Length).IsEqualTo(0);
        await Assert.That(Wire.Hex(message.Bytes.Span)).IsEqualTo(Data);
    }

    // Microsoft says that Azure keeps the first name with the last value:
    // https://github.com/Azure/azure-service-bus-emulator-installer/issues/95
    // The last cases have too many names to compare each with all others.
    [Test]
    [Arguments(0)]
    [Arguments(PropertyMerger.MaxCompared - 5)]
    [Arguments(PropertyMerger.MaxCompared - 4)]
    [Arguments(300)]
    public async Task Merges_application_properties_whose_names_differ_only_in_case(int others)
    {
        (string, string)[] rest = [.. Enumerable.Range(0, others).Select(i => ($"p{i}", Number(i)))];

        var message = Decode(
            ApplicationProperties([("Test", Text("v1")), ("a", "40"), ("tEst", Number(2)), .. rest, ("teSt", "40"), ("tesT", Text("v4"))]),
            Wire.Bytes(Data)).Message;

        await Assert.That(Hex(message, message.Sections.ApplicationProperties))
            .IsEqualTo(Wire.Hex(ApplicationProperties([("Test", Text("v4")), ("a", "40"), .. rest])));
        await Assert.That(Hex(message, message.Sections.Body)).IsEqualTo(Data);
        await Assert.That(HasNoGaps(message)).IsTrue();
    }

    [Test]
    [Arguments("a", "A", DisplayName = "One letter")]
    [Arguments("same", "same", DisplayName = "The same name twice")]
    [Arguments("", "", DisplayName = "Empty names")]
    [Arguments("é", "É", DisplayName = "Not ASCII")]
    [Arguments("ⱥ", "Ⱥ", DisplayName = "Different lengths in UTF-8")]
    public async Task Merges_names_as_rules_compare_them(string first, string second)
    {
        var longName = new string('x', 300);

        var message = Decode(ApplicationProperties((first, "40"), (second, "41"))).Message;
        var longer = Decode(ApplicationProperties((longName + first, "40"), (longName + second, "41"))).Message;

        await Assert.That(GetPairs(message)).IsEqualTo($"{first}=41");
        await Assert.That(GetPairs(longer)).IsEqualTo($"{longName}{first}=41");
    }

    [Test]
    [Arguments("é", "e")]
    [Arguments("\u017f", "s", DisplayName = "Long s")]
    [Arguments("\u212a", "k", DisplayName = "Kelvin sign")]
    [Arguments("\u0131", "I", DisplayName = "Dotless i")]
    public async Task Keeps_names_that_differ_in_more_than_case(string first, string second)
    {
        var sent = ApplicationProperties((first, "40"), (second, "41"));

        await Assert.That(Wire.Hex(Decode(sent).Message.Bytes.Span)).IsEqualTo(Wire.Hex(sent));
    }

    // A symbol has the same name as a string, and keys that are not text have no name.
    [Test]
    [Arguments("00 53 74 c1 09 04 a3 01 61 41 a1 01 41 42", "00 53 74 c1 05 02 a3 01 61 42", DisplayName = "Symbol and string")]
    [Arguments("00 53 74 c1 07 04 53 01 41 53 01 42", "00 53 74 c1 07 04 53 01 41 53 01 42", DisplayName = "Numbers")]
    [Arguments(
        "00 53 74 c1 0c 06 a1 01 61 41 53 01 41 a1 01 41 42", "00 53 74 c1 08 04 a1 01 61 42 53 01 41", DisplayName = "Number between names")]
    public async Task Merges_only_keys_that_are_text(string sent, string expected)
    {
        await Assert.That(Wire.Hex(Decode(Wire.Bytes(sent)).Message.Bytes.Span)).IsEqualTo(expected);
    }

    [Test]
    public async Task Merges_the_same_names_as_a_model()
    {
        string[] parts = ["a", "A", "b", "B", "1", "é", "É", "[", "{"];
        var random = new Random(375);
        var differences = new List<string>();
        for (var i = 0; i < 2_000; i++)
        {
            // Few messages have names that are not ASCII, so that both ways to compare are used.
            var letters = random.Next(4) == 0 ? parts : [.. parts.Where(part => char.IsAscii(part[0]))];
            (string Name, string Value)[] sent =
            [
                .. Enumerable.Range(0, random.Next(1, 2 * PropertyMerger.MaxCompared))
                    .Select(value => (string.Concat(random.GetItems(letters, random.Next(5))), Number(value))),
            ];

            var message = Decode(ApplicationProperties(sent)).Message;

            var expected = sent.GroupBy(property => property.Name, StringComparer.OrdinalIgnoreCase).Select(same => $"{same.First().Name}={same.Last().Value}");
            if (GetPairs(message) != Join(expected))
            {
                differences.Add(Join(sent.Select(property => $"{property.Name}={property.Value}")));
            }
        }

        await Assert.That(differences).IsEmpty();
    }

    [Test]
    public async Task Merges_the_most_application_properties()
    {
        // Each name is there twice, apart from the last.
        const int Count = MessageLimits.MaxApplicationProperties;
        const int Names = (Count + 1) / 2;
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        writer.WriteDescriptor(AmqpDescriptor.ApplicationProperties);
        var map = writer.BeginMap();
        for (var i = 0; i < Count; i++)
        {
            writer.WriteString(i < Names ? $"name{i}" : $"NAME{i - Names}");
            writer.WriteInt64(i);
        }

        writer.EndMap(map, Count);
        writer.Flush();
        writer.Dispose();

        var message = Decode(output.WrittenSpan.ToArray()).Message;

        var expected = Enumerable.Range(0, Names).Select(i => $"name{i}={Number(i + Names < Count ? i + Names : i)}");
        await Assert.That(GetPairs(message)).IsEqualTo(Join(expected));
    }

    [Test]
    [Arguments("ff", DisplayName = "No section")]
    [Arguments("00 53 79 45", DisplayName = "An unknown section")]
    [Arguments("00 53 75 a0 05 01", DisplayName = "A truncated body")]
    [Arguments("00 53 70 c0 03 01 a1 00", DisplayName = "A header field of the wrong type")]
    [Arguments("00 53 72 c1 04 02 a3 05 61", DisplayName = "Annotations with a key that is too long")]
    [Arguments("00 53 71 c1 04 02 a3 05 61", DisplayName = "Delivery annotations with a key that is too long")]
    [Arguments("00 53 72 c1 04 01 a3 01 61", DisplayName = "Annotations with a key but no value")]
    [Arguments("00 53 73 c0 03 01 54 01", DisplayName = "A signed message id")]
    [Arguments("00 53 73 c0 07 06 40 40 40 40 40 41", DisplayName = "A boolean correlation id")]
    [Arguments("00 53 73 c0 04 01 a1 01 ff", DisplayName = "A message id that is not UTF-8")]
    [Arguments("00 53 74 c1 06 02 a1 01 61 a1 05", DisplayName = "A truncated application property")]
    [Arguments("00 53 74 c1 09 02 a1 01 61 73 00 00 d8 00", DisplayName = "An application property with an invalid char")]
    public async Task Returns_an_error_for_a_message_that_cannot_be_parsed(string hex)
    {
        await Assert.That(GetError(Wire.Bytes(hex)).Kind).IsEqualTo(MessageDecodeErrorKind.InvalidAmqp);
    }

    [Test]
    public async Task Refuses_a_partition_key_that_is_not_text()
    {
        await Assert.That(GetError(Annotations(("x-opt-partition-key", "54 01"))).Kind).IsEqualTo(MessageDecodeErrorKind.InvalidAmqp);
    }

    [Test]
    [Arguments("", DisplayName = "No properties")]
    [Arguments("00 53 73 45", DisplayName = "An empty list")]
    [Arguments("00 53 73 c0 02 01 40", DisplayName = "Only a null id")]
    [Arguments("00 80 00 00 00 00 00 00 00 73 d0 00 00 00 05 00 00 00 01 40", DisplayName = "The longest encoding")]
    public async Task Adds_a_new_id_to_a_message_without_one(string properties)
    {
        var sections = new[] { Wire.Bytes(Header), Wire.Bytes(properties), Wire.Bytes(Data), Wire.Bytes(Footer) };

        var first = DecodeWithId(sections);
        var second = DecodeWithId(sections);

        var id = ReadId(first.Message);
        await Assert.That(id!).Matches("^[0-9a-f]{32}$");
        await Assert.That(ReadId(second.Message)).IsNotEqualTo(id);
        await Assert.That(Wire.Hex(first.Message.Bytes.Span)).IsEqualTo($"{Header} 00 53 73 c0 23 01 {Text(id!)} {Data} {Footer}");
        await Assert.That(HasNoGaps(first.Message)).IsTrue();

        // Duplicate detection has nothing to remember.
        await Assert.That(first.Options.MessageId).IsNull();
    }

    // The lengths need a list with sizes of one byte, one that only becomes long with the id, and one that the stack has no room for.
    [Test]
    [Arguments(10)]
    [Arguments(200)]
    [Arguments(5_000)]
    public async Task Keeps_the_other_properties_when_it_adds_an_id(int length)
    {
        (int, string)[] others =
            [(3, Text(new string('s', length))), (5, "98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff"), (10, Text("session"))];

        var item = DecodeWithId(Properties(others), Wire.Bytes(Data));

        var expected = Properties([(0, Text(ReadId(item.Message)!)), .. others]);
        await Assert.That(Wire.Hex(item.Message.Bytes.Span)).IsEqualTo($"{Wire.Hex(expected)} {Data}");
        await Assert.That(item.Options).IsEqualTo(new SendOptions { SessionId = "session" });
        await Assert.That(HasNoGaps(item.Message)).IsTrue();
    }

    [Test]
    [Arguments("a1 02 69 64")]
    [Arguments("a1 00", DisplayName = "An empty id")]
    [Arguments("53 07")]
    [Arguments("98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff")]
    [Arguments("a0 03 01 ab ff")]
    public async Task Does_not_change_an_id_of_the_sender(string encoded)
    {
        var payload = Join(Properties((0, encoded)), Wire.Bytes(Data));

        await Assert.That(Wire.Hex(DecodeWithId(payload).Message.Bytes.Span)).IsEqualTo(Wire.Hex(payload));
    }

    private static string GetPairs(EncodedMessage message) => Pairs(message.GetSection(message.Sections.ApplicationProperties));
}

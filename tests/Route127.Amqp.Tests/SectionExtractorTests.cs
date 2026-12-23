using System.Buffers;
using Route127.Tests.Shared;

namespace Route127.Amqp.Tests;

/// <summary>Compares the sections of a message in chunks with those that <see cref="SectionScanner"/> finds in one block.</summary>
public class SectionExtractorTests
{
    private const string Header = "00 53 70 c0 02 01 41";
    private const string DeliveryAnnotations = "00 53 71 c1 05 02 a3 01 64 41";
    private const string MessageAnnotations = "00 53 72 c1 05 02 a3 01 6d 41";
    private const string Properties = "00 53 73 c0 04 01 a1 01 69";
    private const string ApplicationProperties = "00 53 74 c1 05 02 a1 01 70 41";
    private const string Data = "00 53 75 a0 02 01 02";
    private const string LongData = "00 80 00 00 00 00 00 00 00 75 b0 00 00 00 03 01 02 03";
    private const string Sequence = "00 53 76 c0 02 01 41";
    private const string Value = "00 53 77 a1 01 76";
    private const string DescribedValue = "00 53 77 00 a3 01 78 54 01";
    private const string Footer = "00 53 78 c1 05 02 a3 01 66 41";
    private const string SymbolData = "00 a3 10 61 6d 71 70 3a 64 61 74 61 3a 62 69 6e 61 72 79 a0 02 01 02";

    private static readonly string[] Parts =
    [
        Header, DeliveryAnnotations, MessageAnnotations, Properties, ApplicationProperties, Data, LongData, Sequence, Value, DescribedValue,
        Footer, SymbolData,
    ];

    public static IEnumerable<string> Messages() =>
    [
        "",
        Header,
        Data,
        $"{Header} {DeliveryAnnotations} {MessageAnnotations} {Properties} {ApplicationProperties} {Data} {Footer}",
        $"{Properties} {Data} {LongData} {Data} {Footer}",
        $"{Properties} {SymbolData} {Data} {Footer}",
        $"{ApplicationProperties} {Sequence} {Sequence}",
        $"{ApplicationProperties} {Value} {Footer}",
        DescribedValue,
        "00 53 77 40",
        $"{Header} {MessageAnnotations} {Properties} {Data} {DeliveryAnnotations}",
        $"{Properties} {Header} {Data}",

        // Not messages.
        $"{Data} {Properties} {Data}",
        $"{Data} {Sequence}",
        $"{Data} {Value}",
        $"{Value} {Value}",
        $"{Header} {Header}",
        $"{Footer} {Data}",
        "00 53 75 40",
        "00 53 75 a1 01 61",
        "00 53 76 40",
        "00 53 76 a0 01 61",
        "00 53 6f 40",
        "00 53 79 40",
        "00 a3 03 61 62 63 40",
        "40",
        "00",
        "00 53",
        "00 53 75",
        "00 53 75 a0",
        "00 53 75 a0 05 01",
        "00 53 75 b0 00 00",
        "00 53 75 b0 ff ff ff ff 01",
        "00 53 77 81 00 00",
        "00 53 77 3f",
        $"{Data} 00",
    ];

    [Test]
    [MethodDataSource(nameof(Messages))]
    public async Task Finds_the_same_as_the_scanner_wherever_a_chunk_ends(string hex)
    {
        var message = Wire.Bytes(hex);
        var expected = Scan(message);

        for (var chunkSize = 1; chunkSize <= message.Length + 1; chunkSize++)
        {
            await Assert.That(Extract(message, chunkSize)).IsEqualTo(expected).Because($"the chunks have {chunkSize} bytes");
        }
    }

    [Test]
    public async Task Finds_the_same_as_the_scanner_in_random_messages()
    {
        var random = new Random(395);
        var differences = new List<string>();
        var valid = 0;
        for (var i = 0; i < 20_000; i++)
        {
            var message = Wire.Bytes(string.Join(' ', Enumerable.Range(0, random.Next(1, 6)).Select(_ => Parts[random.Next(Parts.Length)])));
            for (var changes = random.Next(3); changes > 0; changes--)
            {
                message[random.Next(message.Length)] = (byte)random.Next(256);
            }

            message = message[..(random.Next(4) == 0 ? random.Next(message.Length) : message.Length)];
            var expected = Scan(message);
            var actual = Extract(message, random.Next(1, 12));
            valid += IsError(expected) ? 0 : 1;

            // In a message with several errors, the two do not always find the same one first.
            if (actual != expected && !(IsError(actual) && IsError(expected)))
            {
                differences.Add(Wire.Hex(message));
            }
        }

        await Assert.That(differences).IsEmpty();
        await Assert.That(valid).IsGreaterThan(1000);
    }

    [Test]
    [Arguments("described", AmqpLimits.MaxDepth + 1)]
    [Arguments("descriptor", AmqpLimits.MaxDepth + 1)]
    [Arguments("descriptor", 100_000)]
    [Arguments("described", 100_000)]
    [Arguments("described", AmqpLimits.MaxDepth - 5)]
    public async Task Has_the_same_limit_for_the_depth(string kind, int levels)
    {
        byte[] message = [0x00, 0x53, 0x77, .. Wire.Nest(kind, levels)];

        await Assert.That(Extract(message, 7)).IsEqualTo(Scan(message));
    }

    [Test]
    public async Task Many_sections_of_a_body_need_no_more_room_than_one()
    {
        var body = Wire.Bytes(string.Join(' ', Enumerable.Repeat(Data, 1000)));
        var message = ChunkedContent.Split([.. Wire.Bytes(Properties), .. body, .. Wire.Bytes(Footer)], 100);

        var isExtracted = SectionExtractor.TryExtract(message, new byte[30], out _, out var found);

        await Assert.That(isExtracted).IsTrue();
        await Assert.That(found.ToArray().AsSpan().SequenceEqual(body)).IsTrue();
    }

    [Test]
    public async Task Tells_when_the_other_sections_do_not_fit()
    {
        var message = ChunkedContent.Split(Wire.Bytes($"{Properties} {Data} {Footer}"), 4);
        var needed = Wire.Bytes($"{Properties} {Footer}").Length + 5;

        await Assert.That(SectionExtractor.TryExtract(message, new byte[needed], out var length, out _)).IsTrue();
        await Assert.That(length).IsEqualTo(needed);
        for (var i = 0; i < needed; i++)
        {
            await Assert.That(SectionExtractor.TryExtract(message, new byte[i], out _, out _)).IsFalse();
        }
    }

    [Test]
    public async Task The_body_is_not_copied()
    {
        var message = ChunkedContent.Split(Wire.Bytes($"{Properties} {LongData} {Footer}"), 10);

        SectionExtractor.TryExtract(message, new byte[100], out _, out var body);

        await Assert.That(body.Start.GetObject()).IsSameReferenceAs(message.Start.GetObject());
    }

    private static bool IsError(string result) => result.StartsWith("error", StringComparison.Ordinal);

    private static string Scan(byte[] message)
    {
        try
        {
            var layout = SectionScanner.Scan(message);
            return Describe(message, layout, layout.Body.Slice(message));
        }
        catch (AmqpDecodeException exception)
        {
            return $"error {exception.Message}";
        }
    }

    private static string Extract(byte[] message, int chunkSize)
    {
        try
        {
            var copy = new byte[message.Length + 5];
            if (!SectionExtractor.TryExtract(ChunkedContent.Split(message, chunkSize), copy, out var length, out var body))
            {
                return "does not fit";
            }

            var layout = SectionScanner.Scan(copy.AsSpan(0, length));
            return Describe(copy, layout, body.ToArray());
        }
        catch (AmqpDecodeException exception)
        {
            return $"error {exception.Message}";
        }
    }

    private static string Describe(byte[] message, AmqpMessageLayout layout, ReadOnlySpan<byte> body) =>
        $"H={Wire.Hex(layout.Header.Slice(message))};D={Wire.Hex(layout.DeliveryAnnotations.Slice(message))};"
        + $"M={Wire.Hex(layout.MessageAnnotations.Slice(message))};P={Wire.Hex(layout.Properties.Slice(message))};"
        + $"A={Wire.Hex(layout.ApplicationProperties.Slice(message))};B={Wire.Hex(body)};F={Wire.Hex(layout.Footer.Slice(message))};"
        + $"{layout.BodyKind};{layout.IsInOrder}";
}

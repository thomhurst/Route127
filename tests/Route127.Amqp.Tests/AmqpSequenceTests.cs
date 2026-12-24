using System.Buffers;
using Route127.Tests.Shared;

namespace Route127.Amqp.Tests;

/// <summary>Reads values that are split at every position, and compares them with what <see cref="AmqpReader"/> finds in one block.</summary>
public class AmqpSequenceTests
{
    public static IEnumerable<string> Values() =>
    [
        "40", "41", "54 01", "80 00 00 00 00 00 00 00 07", "98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff",
        "a0 03 01 02 03", "b0 00 00 00 03 01 02 03", "a1 02 69 64", "a3 02 69 64",
        "45", "c0 03 02 41 42", "d0 00 00 00 06 00 00 00 02 41 42",
        "c1 05 02 a1 01 61 41", "d1 00 00 00 08 00 00 00 02 a1 01 61 41",
        "00 53 75 a0 02 01 02", "00 00 53 01 53 02 40",

        // Not values.
        "00", "a0", "a0 03 01", "b0 00 00 00", "b0 ff ff ff ff 01", "c0", "d1 00 00 00 09 00 00 00 02 a1 01 61 41", "0f", "",
    ];

    [Test]
    [MethodDataSource(nameof(Values))]
    public async Task Finds_the_same_values_as_the_reader_of_one_block(string value)
    {
        // Another value follows, which must stay unread.
        byte[] bytes = value.Length == 0 ? [] : Wire.Bytes(value + (IsComplete(value) ? " 42" : ""));
        for (var size = 1; size <= Math.Max(1, bytes.Length); size++)
        {
            var message = ChunkedContent.Split(bytes, size);

            await Assert.That(ReadSequence(message)).IsEqualTo(ReadBlock(bytes));
        }
    }

    [Test]
    [Arguments("a0 03 01 02 03", "01 02 03", 0)]
    [Arguments("b0 00 00 00 03 01 02 03", "01 02 03", 0)]
    [Arguments("a0 00", "", 0)]
    [Arguments("45", "", 0)]
    [Arguments("c0 03 02 41 42", "41 42", 2)]
    [Arguments("d0 00 00 00 06 00 00 00 02 41 42", "41 42", 2)]
    [Arguments("c1 05 02 a1 01 61 41", "a1 01 61 41", 2)]
    [Arguments("d1 00 00 00 08 00 00 00 02 a1 01 61 41", "a1 01 61 41", 2)]
    public async Task Returns_the_content_and_the_count(string value, string expected, int expectedCount)
    {
        var bytes = Wire.Bytes(value + " 42");
        for (var size = 1; size <= bytes.Length; size++)
        {
            await Assert.That(Read(ChunkedContent.Split(bytes, size))).IsEqualTo((expected, expectedCount, 1L));
        }

        static (string, int, long) Read(in ReadOnlySequence<byte> message)
        {
            var reader = new SequenceReader<byte>(message);
            var content = AmqpSequence.ReadContent(ref reader, out var count);

            return (Wire.Hex(content.ToArray()), count, reader.Remaining);
        }
    }

    [Test]
    [Arguments("40")]
    [Arguments("a1 01 61")]
    [Arguments("f0 00 00 00 06 00 00 00 01 54 01")]
    [Arguments("c0 00")]
    [Arguments("d0 00 00 00 03 00 00 00")]
    [Arguments("d0 00 00 00 04 ff ff ff ff")]
    [Arguments("c0 03 02 41")]
    public async Task Content_of_another_type_or_without_a_valid_count_is_refused(string value)
    {
        await Assert.That(() =>
        {
            var reader = new SequenceReader<byte>(new ReadOnlySequence<byte>(Wire.Bytes(value)));
            AmqpSequence.ReadContent(ref reader, out _);
        }).Throws<AmqpDecodeException>();
    }

    private static bool IsComplete(string value) =>
        Wire.GetError(Wire.Bytes(value), static (ref AmqpReader reader) => reader.Skip()) is null;

    private static string ReadBlock(byte[] bytes)
    {
        try
        {
            var reader = new AmqpReader(bytes);
            var type = reader.PeekType();
            var value = reader.ReadEncodedValue();

            return $"{type} {Wire.Hex(value)}";
        }
        catch (AmqpDecodeException)
        {
            return "error";
        }
    }

    private static string ReadSequence(in ReadOnlySequence<byte> message)
    {
        try
        {
            var reader = new SequenceReader<byte>(message);
            var type = AmqpSequence.PeekType(reader);
            var value = AmqpSequence.ReadEncoded(ref reader);

            return $"{type} {Wire.Hex(value.ToArray())}";
        }
        catch (AmqpDecodeException)
        {
            return "error";
        }
    }
}

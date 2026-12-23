// Adapted from Azure/azure-amqp at a09e9eb5b166245a9fe11e64cb5f3f0d8657d835
//   test/TestCases/AmqpCodecTests.cs (AmqpCodecList0Test, AmqpCodecArraySmallFixedTest, AmqpCodecArraySmallVariableTest,
//   AmqpCodecNestedArrayValidTest), for the array vectors
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Text;

namespace Route127.Amqp.Tests;

public class ContainerTests
{
    [Test]
    public async Task Writes_lists_and_maps_in_the_shortest_form()
    {
        await Assert.That(Wire.Write(static (ref w) => w.EndList(w.BeginList(), 0))).IsEqualTo("45");
        await Assert.That(Wire.Write(static (ref w) => w.EndMap(w.BeginMap(), 0))).IsEqualTo("c1 01 00");
        await Assert.That(Wire.Write(static (ref w) =>
        {
            var list = w.BeginList();
            w.WriteUInt32(1);
            var map = w.BeginMap();
            w.WriteSymbol("k");
            w.WriteBoolean(true);
            w.EndMap(map, 1);
            w.EndList(list, 2);
        })).IsEqualTo("c0 0a 02 52 01 c1 05 02 a3 01 6b 41");
    }

    [Test]
    [Arguments(254, false)]
    [Arguments(255, true)]
    [Arguments(256, true)]
    public async Task Changes_to_the_long_form_when_the_size_or_count_needs_it(int elements, bool isLong)
    {
        var hex = Wire.Write((ref w) =>
        {
            var list = w.BeginList();
            for (var i = 0; i < elements; i++)
            {
                w.WriteNull();
            }

            w.EndList(list, elements);
        });

        var expected = isLong ? Wire.Container(0xd0, (uint)elements, Enumerable.Repeat((byte)0x40, elements).ToArray())
            : [0xc0, 0xff, 0xfe, .. Enumerable.Repeat((byte)0x40, elements)];
        await Assert.That(hex).IsEqualTo(Wire.Hex(expected));
        await Assert.That(Wire.Validate(Wire.Bytes(hex))).IsNull();
    }

    [Test]
    public async Task Writes_arrays_with_one_constructor_for_all_elements()
    {
        await Assert.That(Wire.Write(static (ref w) => w.WriteInt32Array([1, -1])))
            .IsEqualTo("e0 0a 02 71 00 00 00 01 ff ff ff ff");
        await Assert.That(Wire.Write(static (ref w) => w.WriteInt64Array([1])))
            .IsEqualTo("e0 0a 01 81 00 00 00 00 00 00 00 01");
        await Assert.That(Wire.Write(static (ref w) => w.WriteTimestampArray([1])))
            .IsEqualTo("e0 0a 01 83 00 00 00 00 00 00 00 01");
        await Assert.That(Wire.Write(static (ref w) => w.WriteGuidArray([new Guid("f275ea5e-0c57-4ad7-b11a-b20c563d3b71")])))
            .IsEqualTo("e0 12 01 98 f2 75 ea 5e 0c 57 4a d7 b1 1a b2 0c 56 3d 3b 71");
        await Assert.That(Wire.Write(static (ref w) => w.WriteStringArray("a", "é")))
            .IsEqualTo("e0 0d 02 b1 00 00 00 01 61 00 00 00 02 c3 a9");
        await Assert.That(Wire.Write(static (ref w) => w.WriteSymbolArray("a", "bc")))
            .IsEqualTo("e0 0d 02 b3 00 00 00 01 61 00 00 00 02 62 63");
    }

    [Test]
    public async Task Writes_the_constructor_of_an_empty_array()
    {
        await Assert.That(Wire.Write(static (ref w) => w.WriteInt32Array([]))).IsEqualTo("e0 02 00 71");
        await Assert.That(Wire.Write(static (ref w) => w.WriteInt64Array([]))).IsEqualTo("e0 02 00 81");
        await Assert.That(Wire.Write(static (ref w) => w.WriteTimestampArray([]))).IsEqualTo("e0 02 00 83");
        await Assert.That(Wire.Write(static (ref w) => w.WriteGuidArray([]))).IsEqualTo("e0 02 00 98");
        await Assert.That(Wire.Write(static (ref w) => w.WriteStringArray())).IsEqualTo("e0 02 00 b1");
        await Assert.That(Wire.Write(static (ref w) => w.WriteSymbolArray())).IsEqualTo("e0 02 00 b3");
    }

    [Test]
    public async Task Writes_a_long_array_with_four_byte_sizes()
    {
        var hex = Wire.Write(static (ref w) => w.WriteInt64Array(new long[100]));
        await Assert.That(hex).StartsWith("f0 00 00 03 25 00 00 00 64 81 00");
        await Assert.That(Wire.Validate(Wire.Bytes(hex))).IsNull();
    }

    [Test]
    [Arguments("e0 02 11 43", 0x11, 0L)] // uint0
    [Arguments("f0 00 00 00 05 00 00 00 11 43", 0x11, 0L)]
    [Arguments("e0 02 11 44", 0x11, 0L)] // ulong0
    [Arguments("f0 00 00 00 05 00 00 00 11 44", 0x11, 0L)]
    [Arguments("e0 05 03 52 01 7f ff", 3, 0x7fL)] // smalluint
    [Arguments("f0 00 00 00 08 00 00 00 03 52 01 7f ff", 3, 0x7fL)]
    [Arguments("e0 05 03 53 01 7f ff", 3, 0x7fL)] // smallulong
    [Arguments("e0 05 03 54 01 7f ff", 3, 0x7fL)] // smallint
    [Arguments("e0 05 03 55 01 7f ff", 3, 0x7fL)] // smalllong
    [Arguments("e0 08 03 60 00 01 00 7f 00 ff", 3, 0x7fL)] // ushort
    public async Task Reads_arrays_with_any_integer_constructor(string hex, int expectedCount, long expectedSecond)
    {
        var values = ReadIntegers(Wire.Bytes(hex));
        await Assert.That(values.Length).IsEqualTo(expectedCount);
        await Assert.That(values[1]).IsEqualTo(expectedSecond);
        await Assert.That(Wire.Validate(Wire.Bytes(hex))).IsNull();
    }

    [Test]
    [Arguments("e0 09 02 a0 02 aa 0b 03 33 22 00", "aa 0b|33 22 00")]
    [Arguments("e0 09 02 a1 02 61 62 03 33 34 35", "ab|345")]
    [Arguments("e0 09 02 a3 02 61 62 03 33 34 35", "ab|345")]
    [Arguments("e0 0b 02 b1 00 00 00 01 61 00 00 00 00", "a|")]
    [Arguments("e0 04 02 56 01 00", "True|False")]
    public async Task Reads_arrays_of_other_types(string hex, string expected)
    {
        await Assert.That(Join(Read(Wire.Bytes(hex)))).IsEqualTo(expected);
        await Assert.That(Wire.Validate(Wire.Bytes(hex))).IsNull();
    }

    [Test]
    [Arguments("e0 01 00")] // The .NET encoder leaves the constructor out.
    [Arguments("e0 02 00 a3")]
    [Arguments("f0 00 00 00 04 00 00 00 00")]
    [Arguments("f0 00 00 00 05 00 00 00 00 81")]
    public async Task Reads_an_empty_array_with_or_without_a_constructor(string hex)
    {
        await Assert.That(((object?[])Read(Wire.Bytes(hex))!).Length).IsEqualTo(0);
        await Assert.That(Wire.Validate(Wire.Bytes(hex))).IsNull();
    }

    [Test]
    public async Task Reads_nested_arrays()
    {
        var bytes = Wire.Bytes("f0 00 00 00 17 00 00 00 02 f0 00 00 00 05 00 00 00 03 43 00 00 00 05 00 00 00 02 43");
        var arrays = (object?[])Read(bytes)!;
        await Assert.That(((object?[])arrays[0]!).Length).IsEqualTo(3);
        await Assert.That(((object?[])arrays[1]!).Length).IsEqualTo(2);
        await Assert.That(Wire.Validate(bytes)).IsNull();
    }

    [Test]
    public async Task Reads_arrays_of_described_values()
    {
        // The descriptor is part of the constructor that the elements share (part 1, section 1.2).
        var bytes = Wire.Bytes("e0 08 02 00 a3 01 78 54 05 06");
        var constructor = "";
        var sum = 0L;
        var error = Wire.GetError(bytes, (ref reader) =>
        {
            var elements = reader.ReadArray(out _, out var shared);
            constructor = Wire.Hex(shared);
            sum = elements.ReadInt64() + elements.ReadInt64();
            elements.EnsureEnd();
        });

        await Assert.That(error).IsNull();
        await Assert.That(constructor).IsEqualTo("00 a3 01 78 54");
        await Assert.That(sum).IsEqualTo(11);
        await Assert.That(Wire.Validate(bytes)).IsNull();
    }

    [Test]
    public async Task Skips_a_value_without_reading_it()
    {
        // The list says that it has an element of an unknown type, which only matters to code that reads it.
        var next = 0u;
        var error = Wire.GetError(Wire.Bytes("00 a3 01 78 c0 02 01 ff 52 07"), (ref reader) =>
        {
            reader.Skip();
            next = reader.ReadUInt32();
        });

        await Assert.That(error).IsNull();
        await Assert.That(next).IsEqualTo(7u);
    }

    [Test]
    public async Task Validates_a_value_with_a_reserved_descriptor()
    {
        // Descriptors other than a symbol or ulong are reserved, but "not syntactically invalid" (part 1, section 1.5).
        await Assert.That(static () => AmqpReader.Validate(Wire.Bytes("00 40 40"))).ThrowsNothing();
    }

    [Test]
    public async Task Returns_the_descriptor_of_a_custom_type()
    {
        var bytes = Wire.Bytes(Wire.Write(static (ref w) =>
        {
            w.WriteDescriptor("com.microsoft:timespan"u8);
            w.WriteInt64(5);
        }));
        var descriptor = AmqpDescriptor.Peek(bytes);
        var symbol = Encoding.ASCII.GetString(descriptor.Symbol);
        var code = descriptor.Code;

        await Assert.That(symbol).IsEqualTo("com.microsoft:timespan");
        await Assert.That(code).IsEqualTo(0ul);
    }

    [Test]
    public async Task Writes_the_numeric_descriptor_of_a_vendor_type_in_full()
    {
        await Assert.That(Wire.Write(static (ref w) => w.WriteDescriptor(0x0000013700000007))).IsEqualTo("00 80 00 00 01 37 00 00 00 07");
        await Assert.That(AmqpDescriptor.Peek(Wire.Bytes("00 80 00 00 01 37 00 00 00 07 40")).Code).IsEqualTo(0x0000013700000007ul);
    }

    [Test]
    public async Task Elements_of_an_array_have_no_encoded_form()
    {
        await Assert.That(static () => Wire.GetError(Wire.Bytes("e0 03 01 54 01"), static (ref reader) =>
            reader.ReadArray(out _).ReadEncodedValue())).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Finds_a_key_in_a_map()
    {
        // {symbol a: 1, 5: 2, string b: [3], symbol a: 4}
        var map = Wire.Bytes("c1 17 08 a3 01 61 54 01 54 05 54 02 a1 01 62 c0 03 01 54 03 a3 01 61 54 04");
        await Assert.That(Find(map, "a")).IsEqualTo("54 01");
        await Assert.That(Find(map, "b")).IsEqualTo("c0 03 01 54 03");
        await Assert.That(Find(map, "c")).IsNull();

        byte[] section = [0x00, 0x53, 0x72, .. map];
        await Assert.That(Find(section, "a")).IsEqualTo("54 01");
        await Assert.That(new AmqpMapReader(section).Count).IsEqualTo(4);
        await Assert.That(Find([], "a")).IsNull();
        await Assert.That(Find([0x40], "a")).IsNull();
    }

    [Test]
    [Arguments("", "")]
    [Arguments("40", "")]
    [Arguments("e0 01 00", "")]
    [Arguments("a3 01 61", "a")] // one symbol instead of an array
    [Arguments("a1 01 61", "a")]
    [Arguments("e0 05 02 a3 01 61 00", "a|")]
    public async Task Reads_a_field_with_several_symbols(string hex, string expected)
    {
        var symbols = new List<string>();
        foreach (var symbol in new AmqpSymbolReader(Wire.Bytes(hex)))
        {
            symbols.Add(Encoding.ASCII.GetString(symbol));
        }

        await Assert.That(string.Join('|', symbols)).IsEqualTo(expected);
    }

    private static string? Find(byte[] map, string key) =>
        AmqpMapReader.TryFind(map, Encoding.ASCII.GetBytes(key), out var value) ? Wire.Hex(value) : null;

    private static object? Read(byte[] bytes)
    {
        var reader = new AmqpReader(bytes);
        var value = Wire.ReadObject(ref reader);
        reader.EnsureEnd();
        return value;
    }

    private static string Join(object? values) => string.Join('|', (object?[])values!);

    private static long[] ReadIntegers(byte[] bytes)
    {
        var elements = new AmqpReader(bytes).ReadArray(out var count);
        var values = new long[count];
        for (var i = 0; i < count; i++)
        {
            values[i] = elements.ReadInt64();
        }

        elements.EnsureEnd();
        return values;
    }

    [Test]
    public async Task The_remaining_bytes_of_a_map_are_the_pairs_that_are_left()
    {
        await Assert.That(GetRemaining(pairsToSkip: 0)).IsEqualTo("54 01 54 02 54 03 54 04");
        await Assert.That(GetRemaining(pairsToSkip: 1)).IsEqualTo("54 03 54 04");
        await Assert.That(GetRemaining(pairsToSkip: 2)).IsEqualTo("");

        static string GetRemaining(int pairsToSkip)
        {
            var map = new AmqpReader(Wire.Bytes("c1 09 04 54 01 54 02 54 03 54 04")).ReadMap(out _);
            for (var i = 0; i < pairsToSkip * 2; i++)
            {
                map.Skip();
            }

            return Wire.Hex(map.Remaining);
        }
    }
}

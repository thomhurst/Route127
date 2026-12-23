// Adapted from Azure/azure-amqp at a09e9eb5b166245a9fe11e64cb5f3f0d8657d835
//   test/TestCases/AmqpCodecTests.cs (AmqpCodecSingleValueTest, AmqpCodecTimeStampPrecisionTest,
//   AmqpCodecTimeStampMaxValueTest, AmqpCodecCharRejectsSurrogatesTest), for the vectors
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Globalization;
using System.Text;

namespace Route127.Amqp.Tests;

public class PrimitiveTests
{
    private static readonly string Text300 = new('a', 300);

    /// <summary>A value, the form that must be written, and the other forms that must be read.</summary>
    public static IEnumerable<Func<PrimitiveCase>> Cases()
    {
        yield return () => new("null", "40", [], static (ref w) => w.WriteNull(), null);
        yield return () => new("true", "41", ["56 01"], static (ref w) => w.WriteBoolean(true), true);
        yield return () => new("false", "42", ["56 00"], static (ref w) => w.WriteBoolean(false), false);
        yield return () => new("ubyte", "50 33", [], static (ref w) => w.WriteUByte(0x33), (byte)0x33);
        yield return () => new("ushort", "60 12 34", [], static (ref w) => w.WriteUInt16(0x1234), (ushort)0x1234);
        yield return () => new("uint 0", "43", ["52 00", "70 00 00 00 00"], static (ref w) => w.WriteUInt32(0), 0u);
        yield return () => new("uint small", "52 e1", ["70 00 00 00 e1"], static (ref w) => w.WriteUInt32(0xe1), 0xe1u);
        yield return () => new("uint 255", "52 ff", [], static (ref w) => w.WriteUInt32(255), 255u);
        yield return () => new("uint 256", "70 00 00 01 00", [], static (ref w) => w.WriteUInt32(256), 256u);
        yield return () => new("uint", "70 ed cb a0 98", [], static (ref w) => w.WriteUInt32(0xedcba098), 0xedcba098u);
        yield return () => new("ulong 0", "44", ["53 00", "80 00 00 00 00 00 00 00 00"], static (ref w) => w.WriteUInt64(0), 0ul);
        yield return () => new("ulong small", "53 f2", ["80 00 00 00 00 00 00 00 f2"], static (ref w) => w.WriteUInt64(0xf2), 0xf2ul);
        yield return () => new("ulong", "80 12 34 56 78 ed cb a0 98", [], static (ref w) => w.WriteUInt64(0x12345678edcba098), 0x12345678edcba098ul);
        yield return () => new("ulong max", "80 ff ff ff ff ff ff ff ff", [], static (ref w) => w.WriteUInt64(ulong.MaxValue), ulong.MaxValue);
        yield return () => new("byte", "51 ec", [], static (ref w) => w.WriteSByte(-20), (sbyte)-20);
        yield return () => new("short", "61 56 78", [], static (ref w) => w.WriteInt16(0x5678), (short)0x5678);
        yield return () => new("int small", "54 b3", ["71 ff ff ff b3"], static (ref w) => w.WriteInt32(-77), -77);
        yield return () => new("int -128", "54 80", [], static (ref w) => w.WriteInt32(-128), -128);
        yield return () => new("int -129", "71 ff ff ff 7f", [], static (ref w) => w.WriteInt32(-129), -129);
        yield return () => new("int 128", "71 00 00 00 80", [], static (ref w) => w.WriteInt32(128), 128);
        yield return () => new("int", "71 56 78 9a 00", [], static (ref w) => w.WriteInt32(0x56789a00), 0x56789a00);
        yield return () => new("long small", "55 22", ["81 00 00 00 00 00 00 00 22"], static (ref w) => w.WriteInt64(0x22), 0x22L);
        yield return () => new("long 128", "81 00 00 00 00 00 00 00 80", [], static (ref w) => w.WriteInt64(128), 128L);
        yield return () => new("long", "81 ff ff ff e6 21 42 fe 39", [], static (ref w) => w.WriteInt64(-111111111111), -111111111111);
        yield return () => new("float", "72 c2 b1 c2 8f", [], static (ref w) => w.WriteSingle(-88.88f), -88.88f);
        yield return () => new("double", "82 42 d9 43 84 93 bc 71 ce", [], static (ref w) => w.WriteDouble(111111111111111.22222222222), 111111111111111.22222222222);
        yield return () => new("decimal32", "74 30 92 d6 87", [], static (ref w) => w.WriteDecimal([0x30, 0x92, 0xd6, 0x87]), "30 92 d6 87");
        yield return () => new("decimal64", "84 b1 04 62 d5 3d 21 6e f4", [], static (ref w) => w.WriteDecimal([0xb1, 0x04, 0x62, 0xd5, 0x3d, 0x21, 0x6e, 0xf4]), "b1 04 62 d5 3d 21 6e f4");
        yield return () => new("decimal128", "94 30 40 00 00 00 00 00 00 00 00 00 00 00 00 00 01", [], static (ref w) => w.WriteDecimal([0x30, 0x40, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]), "30 40 00 00 00 00 00 00 00 00 00 00 00 00 00 01");
        yield return () => new("char", "73 00 00 00 41", [], static (ref w) => w.WriteChar(new Rune('A')), new Rune('A'));
        yield return () => new("char above 16 bits", "73 00 01 f6 00", [], static (ref w) => w.WriteChar(new Rune(0x1f600)), new Rune(0x1f600));
        yield return () => new("timestamp", "83 00 00 01 1d 59 8d 1e a0", [], static (ref w) => w.WriteTimestamp(1225568100000), new DateTime(2008, 11, 1, 19, 35, 0, DateTimeKind.Utc));
        yield return () => new("uuid", "98 f2 75 ea 5e 0c 57 4a d7 b1 1a b2 0c 56 3d 3b 71", [], static (ref w) => w.WriteGuid(new Guid("f275ea5e-0c57-4ad7-b11a-b20c563d3b71")), new Guid("f275ea5e-0c57-4ad7-b11a-b20c563d3b71"));
        yield return () => new("binary", "a0 02 aa 0b", ["b0 00 00 00 02 aa 0b"], static (ref w) => w.WriteBinary([0xaa, 0x0b]), "aa 0b");
        yield return () => new("empty binary", "a0 00", ["b0 00 00 00 00"], static (ref w) => w.WriteBinary([]), "");
        yield return () => new("symbol", "a3 04 61 6d 71 70", ["b3 00 00 00 04 61 6d 71 70"], static (ref w) => w.WriteSymbol("amqp"u8), "amqp");
        yield return () => new("symbol from text", "a3 04 61 6d 71 70", [], static (ref w) => w.WriteSymbol("amqp"), "amqp");
        yield return () => new("string", "a1 04 61 6d 71 70", ["b1 00 00 00 04 61 6d 71 70"], static (ref w) => w.WriteString("amqp"), "amqp");
        yield return () => new("string from UTF-8", "a1 03 e2 82 ac", [], static (ref w) => w.WriteString("€"u8), "€");
        yield return () => new("long string", "b1 00 00 01 2c " + Wire.Hex(Encoding.UTF8.GetBytes(Text300)), [], static (ref w) => w.WriteString(Text300), Text300);
        yield return () => new("long symbol", "b3 00 00 01 2c " + Wire.Hex(Encoding.UTF8.GetBytes(Text300)), [], static (ref w) => w.WriteSymbol(Text300), Text300);
        yield return () => new("long binary", "b0 00 00 01 00 " + Wire.Hex(new byte[256]), [], static (ref w) => w.WriteBinary(new byte[256]), Wire.Hex(new byte[256]));
        yield return () => new("null string", "40", [], static (ref w) => w.WriteString((string?)null), null);
    }

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Writes_the_expected_form(PrimitiveCase testCase)
    {
        await Assert.That(Wire.Write(testCase.Write)).IsEqualTo(testCase.Written);
    }

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Reads_every_form(PrimitiveCase testCase)
    {
        foreach (var form in testCase.OtherForms.Append(testCase.Written))
        {
            object? value = null;
            var error = Wire.GetError(Wire.Bytes(form), (ref reader) => value = Wire.ReadObject(ref reader));

            await Assert.That(error).IsNull();
            await Assert.That(value).IsEqualTo(testCase.Value);
            await Assert.That(Wire.Validate(Wire.Bytes(form))).IsNull();
        }
    }

    [Test]
    [MethodDataSource(nameof(Cases))]
    public async Task Refuses_every_truncated_form(PrimitiveCase testCase)
    {
        foreach (var form in testCase.OtherForms.Append(testCase.Written))
        {
            var bytes = Wire.Bytes(form);
            for (var length = 0; length < bytes.Length; length++)
            {
                await Assert.That(Wire.GetError(bytes[..length], static (ref reader) => Wire.ReadObject(ref reader))).IsNotNull();
                await Assert.That(Wire.GetError(bytes[..length], static (ref reader) => reader.Skip())).IsNotNull();
                await Assert.That(Wire.Validate(bytes[..length])).IsNotNull();
            }
        }
    }

    [Test]
    [Arguments("50 07")]
    [Arguments("60 00 07")]
    [Arguments("52 07")]
    [Arguments("70 00 00 00 07")]
    [Arguments("53 07")]
    [Arguments("80 00 00 00 00 00 00 00 07")]
    [Arguments("51 07")]
    [Arguments("61 00 07")]
    [Arguments("54 07")]
    [Arguments("71 00 00 00 07")]
    [Arguments("55 07")]
    [Arguments("81 00 00 00 00 00 00 00 07")]
    public async Task Reads_an_integer_of_any_type(string hex)
    {
        var bytes = Wire.Bytes(hex);
        await Assert.That((int)new AmqpReader(bytes).ReadByte()).IsEqualTo(7);
        await Assert.That((int)new AmqpReader(bytes).ReadUInt16()).IsEqualTo(7);
        await Assert.That(new AmqpReader(bytes).ReadUInt32()).IsEqualTo(7u);
        await Assert.That(new AmqpReader(bytes).ReadUInt64()).IsEqualTo(7ul);
        await Assert.That(new AmqpReader(bytes).ReadInt32()).IsEqualTo(7);
        await Assert.That(new AmqpReader(bytes).ReadInt64()).IsEqualTo(7L);
        await Assert.That(new AmqpReader(bytes).ReadWholeNumber()).IsEqualTo(7L);
    }

    [Test]
    public async Task Refuses_an_integer_that_does_not_fit()
    {
        await Assert.That(Wire.GetError(Wire.Bytes("54 ff"), static (ref r) => r.ReadUInt32())).IsNotNull();
        await Assert.That(Wire.GetError(Wire.Bytes("54 ff"), static (ref r) => r.ReadUInt64())).IsNotNull();
        await Assert.That(Wire.GetError(Wire.Bytes("70 00 00 01 00"), static (ref r) => r.ReadByte())).IsNotNull();
        await Assert.That(Wire.GetError(Wire.Bytes("70 00 01 00 00"), static (ref r) => r.ReadUInt16())).IsNotNull();
        await Assert.That(Wire.GetError(Wire.Bytes("70 80 00 00 00"), static (ref r) => r.ReadInt32())).IsNotNull();
        await Assert.That(Wire.GetError(Wire.Bytes("81 00 00 00 01 00 00 00 00"), static (ref r) => r.ReadUInt32())).IsNotNull();

        // The bits of these are a negative long.
        const string large = "80 ff ff ff ff ff ff ff ff";
        await Assert.That(Wire.GetError(Wire.Bytes(large), static (ref r) => r.ReadInt64())).IsNotNull();
        await Assert.That(Wire.GetError(Wire.Bytes(large), static (ref r) => r.ReadInt32())).IsNotNull();
        await Assert.That(Wire.GetError(Wire.Bytes(large), static (ref r) => r.ReadUInt32())).IsNotNull();
    }

    [Test]
    public async Task Reads_a_whole_double_as_an_integer_only_when_asked()
    {
        await Assert.That(new AmqpReader(Wire.Bytes("82 40 45 00 00 00 00 00 00")).ReadWholeNumber()).IsEqualTo(42L);
        await Assert.That(new AmqpReader(Wire.Bytes("72 42 28 00 00")).ReadWholeNumber()).IsEqualTo(42L);
        await Assert.That(new AmqpReader(Wire.Bytes("82 c3 e0 00 00 00 00 00 00")).ReadWholeNumber()).IsEqualTo(long.MinValue);
        await Assert.That(Wire.GetError(Wire.Bytes("82 40 45 00 00 00 00 00 00"), static (ref r) => r.ReadInt64())).IsNotNull();
    }

    [Test]
    [Arguments("82 40 45 40 00 00 00 00 00")] // 42.5
    [Arguments("82 43 e0 00 00 00 00 00 00")] // 2^63
    [Arguments("82 7f f0 00 00 00 00 00 00")] // Infinity
    [Arguments("82 7f f8 00 00 00 00 00 00")] // NaN
    public async Task Refuses_a_double_that_is_not_a_long(string hex)
    {
        await Assert.That(Wire.GetError(Wire.Bytes(hex), static (ref r) => r.ReadWholeNumber())).IsNotNull();
    }

    [Test]
    public async Task Accepts_a_symbol_as_a_string_and_the_reverse()
    {
        await Assert.That(new AmqpReader(Wire.Bytes("a3 01 61")).ReadString()).IsEqualTo("a");
        await Assert.That(Encoding.ASCII.GetString(new AmqpReader(Wire.Bytes("a1 01 61")).ReadSymbol())).IsEqualTo("a");
        await Assert.That(Wire.GetError(Wire.Bytes("a1 02 c3 a9"), static (ref r) => r.ReadSymbol())).IsNotNull();
    }

    [Test]
    [Arguments("a1 02 98 99")] // not UTF-8
    [Arguments("a1 03 ed a0 80")] // a surrogate in UTF-8
    [Arguments("a3 02 c3 a9")] // not ASCII
    [Arguments("73 00 00 d8 00")] // the first surrogate
    [Arguments("73 00 00 df ff")] // the last surrogate
    [Arguments("73 00 11 00 00")] // above Unicode
    [Arguments("73 ff ff ff ff")]
    [Arguments("56 02")] // a boolean that is neither 0 nor 1
    [Arguments("46")] // unknown constructors
    [Arguments("57 00")]
    [Arguments("a2 01 00")]
    [Arguments("c2 01 00")]
    [Arguments("ff")]
    [Arguments("b0 7f ff ff ff")] // AmqpCodecBinaryCountBoundsCheckTest
    [Arguments("b0 ff ff ff ff")]
    [Arguments("a0 ff")]
    [Arguments("40 40")] // two values
    public async Task Refuses_an_invalid_value(string hex)
    {
        await Assert.That(Wire.Validate(Wire.Bytes(hex))).IsNotNull();
        await Assert.That(Wire.GetError(Wire.Bytes(hex), static (ref reader) => Wire.ReadObject(ref reader))).IsNotNull();
    }

    [Test]
    public async Task Every_typed_read_refuses_another_type()
    {
        Wire.ReadAction[] reads =
        [
            static (ref r) => r.ReadBoolean(), static (ref r) => r.ReadInt64(), static (ref r) => r.ReadSingle(),
            static (ref r) => r.ReadDouble(), static (ref r) => r.ReadDecimal(), static (ref r) => r.ReadChar(),
            static (ref r) => r.ReadTimestamp(), static (ref r) => r.ReadGuid(), static (ref r) => r.ReadBinary(),
            static (ref r) => r.ReadUtf8(), static (ref r) => r.ReadList(out _), static (ref r) => r.ReadMap(out _),
            static (ref r) => r.ReadArray(out _), static (ref r) => r.ReadDescriptor(),
        ];

        foreach (var read in reads)
        {
            await Assert.That(Wire.GetError([0x40], read)).IsNotNull();
        }
    }

    [Test]
    public async Task Refuses_to_write_what_is_not_valid()
    {
        await Assert.That(static () => Wire.Write(static (ref w) => w.WriteSymbol("é"))).Throws<ArgumentException>();
        await Assert.That(static () => Wire.Write(static (ref w) => w.WriteSymbol("é"u8))).Throws<ArgumentException>();
        await Assert.That(static () => Wire.Write(static (ref w) => w.WriteSymbolArray("a", "é"))).Throws<ArgumentException>();
        await Assert.That(static () => Wire.Write(static (ref w) => w.WriteDecimal([1, 2]))).Throws<ArgumentException>();
    }

    [Test]
    [Arguments(-10001, -1)]
    [Arguments(-9999, 0)]
    [Arguments(0, 0)]
    [Arguments(9999, 0)]
    [Arguments(10000, 1)]
    public async Task Cuts_a_time_to_milliseconds(long ticks, long expected)
    {
        await Assert.That(AmqpTimestamp.FromDateTime(DateTime.UnixEpoch.AddTicks(ticks))).IsEqualTo(expected);
    }

    [Test]
    [Arguments(253402300800000, "9999-12-31T23:59:59.9999999Z")] // what the SDKs send for "never"
    [Arguments(253402300799999, "9999-12-31T23:59:59.9999999Z")]
    [Arguments(253402300799998, "9999-12-31T23:59:59.9980000Z")]
    [Arguments(long.MaxValue, "9999-12-31T23:59:59.9999999Z")]
    [Arguments(-1, "1969-12-31T23:59:59.9990000Z")]
    [Arguments(-62135596800000, "0001-01-01T00:00:00.0000000Z")]
    [Arguments(-62135596800001, "0001-01-01T00:00:00.0000000Z")]
    [Arguments(long.MinValue, "0001-01-01T00:00:00.0000000Z")]
    public async Task Clamps_a_timestamp_to_the_range_of_DateTime(long milliseconds, string expected)
    {
        await Assert.That(AmqpTimestamp.ToDateTime(milliseconds).ToString("O", CultureInfo.InvariantCulture)).IsEqualTo(expected);

        // The raw value stays available.
        byte[] bytes = Wire.Bytes(Wire.Write((ref w) => w.WriteTimestamp(milliseconds)));
        await Assert.That(new AmqpReader(bytes).ReadTimestamp()).IsEqualTo(milliseconds);
    }

    [Test]
    [Arguments(long.MinValue, false)]
    [Arguments(-62135596800001, false)]
    [Arguments(-62135596800000, true)]
    [Arguments(253402300800000, true)]
    [Arguments(253402300800001, false)]
    [Arguments(long.MaxValue, false)]
    public async Task Knows_the_range_of_DateTime(long milliseconds, bool expected)
    {
        await Assert.That(AmqpTimestamp.IsInRange(milliseconds)).IsEqualTo(expected);
    }

    [Test]
    public async Task Converts_the_ends_of_the_range_of_DateTime()
    {
        await Assert.That(AmqpTimestamp.FromDateTime(DateTime.MaxValue)).IsEqualTo(253402300800000);
        await Assert.That(AmqpTimestamp.FromDateTime(DateTime.MinValue)).IsEqualTo(-62135596800000);
    }

    public sealed record PrimitiveCase(string Name, string Written, string[] OtherForms, Wire.WriteAction Write, object? Value)
    {
        public override string ToString() => Name;
    }
}

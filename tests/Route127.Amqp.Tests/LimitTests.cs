// Adapted from Azure/azure-amqp at a09e9eb5b166245a9fe11e64cb5f3f0d8657d835
//   test/TestCases/AmqpCodecTests.cs (AmqpCodecArrayCountBoundsCheckTest, AmqpCodecArrayIntegerOverflowTest,
//   AmqpCodecNegativeCountRejectedTest, AmqpCodecZeroWidthCountExceedsLimitTest, AmqpCodecNestedArrayDepthTest,
//   AmqpCodecNestedDescribedTypeDepthTest, AmqpCodecNestedDescribedDescriptorDepthTest, AmqpCodecNestedListDepthTest,
//   AmqpCodecNestedMapDepthTest)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.
//
// Adapted from Azure/azure-sdk-for-python at e8924c9a16d17c7e2691e0d4546b6815a212ad4a
//   sdk/servicebus/azure-servicebus/tests/unittests/test_decode_bounds.py (test_decode_accepts_nesting_at_limit,
//   test_decode_rejects_excessive_nesting, test_decode_map_large_rejects_odd_count,
//   test_decode_map_small_rejects_odd_count, test_decode_frame_rejects_deeply_nested_field)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

namespace Route127.Amqp.Tests;

public class LimitTests
{
    [Test]
    [Arguments("list")]
    [Arguments("map")]
    [Arguments("array")]
    [Arguments("described")]
    [Arguments("descriptor")]
    [Arguments("mixed")]
    public async Task Allows_64_levels_and_refuses_more(string kind)
    {
        await Assert.That(Wire.Validate(Wire.Nest(kind, 64))).IsNull();
        await Assert.That(Wire.Validate(Wire.Nest(kind, 65))).IsEqualTo("The value is nested too deeply.");
        await Assert.That(Wire.Validate(Wire.Nest(kind, 10_000))).IsEqualTo("The value is nested too deeply.");
    }

    [Test]
    [Arguments("list")]
    [Arguments("map")]
    [Arguments("array")]
    [Arguments("described")]
    public async Task The_depth_limit_also_applies_without_validation(string kind)
    {
        await Assert.That(Wire.GetError(Wire.Nest(kind, 64), static (ref r) => Wire.ReadObject(ref r))).IsNull();
        await Assert.That(Wire.GetError(Wire.Nest(kind, 10_000), static (ref r) => Wire.ReadObject(ref r))).IsNotNull();
    }

    [Test]
    [Arguments("described")]
    [Arguments("descriptor")]
    public async Task Skipping_does_not_recurse_without_a_limit(string kind)
    {
        await Assert.That(Wire.GetError(Wire.Nest(kind, 64), static (ref r) => r.Skip())).IsNull();
        await Assert.That(Wire.GetError(Wire.Nest(kind, 1_000_000 / 4), static (ref r) => r.Skip())).IsNotNull();
    }

    [Test]
    public async Task The_descriptors_in_the_constructor_of_an_array_count_as_levels()
    {
        await Assert.That(Wire.Validate(ArrayOfDescribed(63))).IsNull();
        await Assert.That(Wire.Validate(ArrayOfDescribed(64))).IsNotNull();
        await Assert.That(Wire.GetError(ArrayOfDescribed(64), static (ref r) => r.ReadArray(out _))).IsNotNull();
        await Assert.That(Wire.GetError(ArrayOfDescribed(200_000), static (ref r) => r.ReadArray(out _))).IsNotNull();

        static byte[] ArrayOfDescribed(int descriptors) =>
            Wire.Container(0xf0, 1, [.. Enumerable.Repeat<byte[]>([0x00, 0x44], descriptors).SelectMany(d => d), 0x43]);
    }

    [Test]
    public async Task A_field_of_a_performative_is_checked_with_its_nesting()
    {
        // The described list of the performative is two of the levels.
        await Assert.That(GetOpenError(Wire.Nest("list", 61))).IsNull();
        await Assert.That(GetOpenError(Wire.Nest("list", 62))).IsNotNull();

        static string? GetOpenError(byte[] value)
        {
            // An open whose properties are {null: value}.
            byte[] fields = [0xa1, 0x00, .. Enumerable.Repeat((byte)0x40, 8), .. Wire.Container(0xd1, 2, [0x40, .. value])];
            byte[] open = [0x00, 0x53, 0x10, .. Wire.Container(0xd0, 10, fields)];
            return Wire.GetError(open, (ref r) =>
            {
                AmqpOpen.Decode(open);
                r.Skip();
            });
        }
    }

    [Test]
    [Arguments((byte)0xd0)]
    [Arguments((byte)0xd1)]
    [Arguments((byte)0xf0)]
    public async Task Allows_65536_elements_and_refuses_more(byte code)
    {
        await Assert.That(Wire.Validate(Build(65_536))).IsNull();
        await Assert.That(Wire.Validate(Build(65_538))).IsEqualTo("A list, map or array has too many elements.");

        byte[] Build(int count)
        {
            var nulls = Enumerable.Repeat((byte)0x40, count).ToArray();
            return code == 0xf0
                ? Wire.Container(code, (uint)count, [0x50, .. nulls])
                : Wire.Container(code, (uint)count, nulls);
        }
    }

    [Test]
    [Arguments((byte)0x40)]
    [Arguments((byte)0x41)]
    [Arguments((byte)0x42)]
    [Arguments((byte)0x43)]
    [Arguments((byte)0x44)]
    [Arguments((byte)0x45)]
    public async Task Limits_the_elements_without_bytes_over_all_nested_arrays(byte code)
    {
        await Assert.That(Wire.Validate(Wire.Container(0xf0, 65_536, [code]))).IsNull();
        await Assert.That(Wire.Validate(Wire.Container(0xf0, 65_537, [code]))).IsNotNull();

        await Assert.That(Wire.Validate(Wire.Container(0xd0, 2, TwoArrays(32_768, 32_768)))).IsNull();
        await Assert.That(Wire.Validate(Wire.Container(0xd0, 2, TwoArrays(32_768, 32_769))))
            .IsEqualTo("The value has too many elements without bytes.");

        // The same in an array of arrays, where the inner arrays have no constructor of their own.
        byte[] inner = [.. Wire.Container(0xf0, 32_769, [code]).AsSpan(1), .. Wire.Container(0xf0, 32_769, [code]).AsSpan(1)];
        await Assert.That(Wire.Validate(Wire.Container(0xf0, 2, [0xf0, .. inner])))
            .IsEqualTo("The value has too many elements without bytes.");

        byte[] TwoArrays(uint first, uint second) =>
            [.. Wire.Container(0xf0, first, [code]), .. Wire.Container(0xf0, second, [code])];
    }

    /// <summary>Constructors that a hostile array can combine with a huge count.</summary>
    public static IEnumerable<byte> AllConstructors() =>
    [
        0x00, 0x40, 0x41, 0x42, 0x43, 0x44, 0x45, 0x50, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56, 0x60, 0x61, 0x70, 0x71, 0x72, 0x73,
        0x74, 0x80, 0x81, 0x82, 0x83, 0x84, 0x94, 0x98, 0xa0, 0xa1, 0xa3, 0xb0, 0xb1, 0xb3, 0xc0, 0xc1, 0xd0, 0xd1, 0xe0, 0xf0,
    ];

    [Test]
    [MethodDataSource(nameof(AllConstructors))]
    public async Task Refuses_a_huge_count_without_allocating_for_it(byte constructor)
    {
        foreach (var count in (uint[])[60_000, 0x7fffffff, 0x80000000, 0xffffffff])
        {
            // 60,000 is below the element limit, so only the size of the array can refuse it.
            if (count == 60_000 && constructor is >= 0x40 and <= 0x45)
            {
                continue;
            }

            var bytes = Wire.Container(0xf0, count, [constructor]);
            string? error = null;
            var before = GC.GetAllocatedBytesForCurrentThread();
            error = Wire.Validate(bytes);
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            await Assert.That(error).IsNotNull();
            await Assert.That(allocated).IsLessThan(16 * 1024);
        }
    }

    [Test]
    [Arguments("c1 04 03 40 40 40")] // odd map counts
    [Arguments("d1 00 00 00 07 00 00 00 03 40 40 40")]
    [Arguments("d0 00 00 00 05 7f ff ff ff 40")] // counts above the content
    [Arguments("d1 00 00 00 05 7f ff ff fe 40")]
    [Arguments("c0 02 02 40")]
    [Arguments("c1 02 02 40")]
    [Arguments("c0 00")] // no room for the count
    [Arguments("c1 00")]
    [Arguments("e0 00")]
    [Arguments("d0 00 00 00 03 00 00 00")]
    [Arguments("d0 ff ff ff ff 00 00 00 01 40")] // sizes above the content
    [Arguments("d0 7f ff ff ff 00 00 00 01 40")]
    [Arguments("c0 03 01 40")]
    [Arguments("c0 03 01 40 40")] // elements that do not fill the size
    [Arguments("c0 02 00 40")]
    [Arguments("c1 04 02 40 40 40")]
    [Arguments("e0 05 01 54 01 02 03")]
    [Arguments("e0 03 00 54 01")]
    [Arguments("e0 03 02 40 40")]
    [Arguments("e0 05 01 a1 01 61 61")]
    [Arguments("e0 04 01 a1 05 61")] // an element that leaves the array
    [Arguments("e0 01 01")] // elements without a constructor
    [Arguments("e0 02 01 ff")]
    [Arguments("e0 02 01 00")]
    [Arguments("e0 04 01 56 02 00")]
    [Arguments("e0 06 01 73 00 00 d8 00")]
    [Arguments("e0 05 01 00 a3 01 ff 43")] // an invalid descriptor in a constructor
    [Arguments("e0 07 01 00 a3 01 ff 54 01")]
    [Arguments("f0 00 00 00 05 7f ff ff ff 80")]
    [Arguments("f0 00 00 00 08 ff ff ff ff 70 00 00 01")]
    [Arguments("c0 03 01 a1 05")] // an element that leaves the list
    [Arguments("00")]
    [Arguments("00 53 10")]
    public async Task Refuses_a_malformed_container(string hex)
    {
        await Assert.That(Wire.Validate(Wire.Bytes(hex))).IsNotNull();
        if (!hex.Contains("a3 01 ff", StringComparison.Ordinal))
        {
            await Assert.That(Wire.GetError(Wire.Bytes(hex), static (ref r) => Wire.ReadObject(ref r))).IsNotNull();
        }
    }

    [Test]
    public async Task Refuses_to_read_past_the_last_element()
    {
        await Assert.That(Wire.GetError(Wire.Bytes("c0 02 01 40 40"), static (ref r) =>
        {
            var list = r.ReadList(out _);
            list.TryReadNull();
            list.Skip();
        })).IsEqualTo("The container has no more elements.");
    }

    [Test]
    public async Task Random_bytes_give_no_other_exception()
    {
        var random = new Random(127);
        for (var i = 0; i < 50_000; i++)
        {
            var bytes = new byte[random.Next(1, 40)];
            random.NextBytes(bytes);
            bytes[0] = AllConstructors().ElementAt(random.Next(40));

            // Any exception other than a decode error escapes and fails the test.
            var error = Wire.Validate(bytes);
            Wire.GetError(bytes, static (ref r) => r.Skip());
            Wire.GetError(bytes, static (ref r) => r.ReadDescriptor());
            Wire.GetError(bytes, (ref r) =>
            {
                SectionScanner.Scan(bytes);
                r.Skip();
            });

            if (error is null)
            {
                await Assert.That(Wire.GetError(bytes, static (ref r) => r.Skip())).IsNull();
            }
        }
    }
}

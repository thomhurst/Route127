using Route127.Tests.Shared.Fuzzing;

namespace Route127.Amqp.Tests.Fuzzing;

/// <summary>Valid input of each kind. Mutations of it get further into the decoder than those of malformed input.</summary>
internal static class FuzzInputs
{
    public static IEnumerable<FuzzInput> Values()
    {
        foreach (var testCase in PrimitiveTests.Cases().Select(create => create()))
        {
            foreach (var form in testCase.OtherForms.Prepend(testCase.Written))
            {
                yield return Create(testCase.Name, form);
            }
        }

        yield return Create("empty list", "45");
        yield return Create("list", "c0 07 03 41 a1 01 61 54 05");
        yield return Create("long list in a list", "d0 00 00 00 0c 00 00 00 02 40 c0 05 02 52 07 53 08");
        yield return Create("map in a map", "c1 0e 02 a3 01 6b c1 08 04 a1 01 61 43 54 02 40");
        yield return Create("long map", "d1 00 00 00 0a 00 00 00 02 a1 01 6b a1 01 76");
        yield return Create("empty array", "e0 01 00");
        yield return Create("int array", "e0 0a 02 71 00 00 00 01 ff ff ff ff");
        yield return Create("small int array", "e0 04 02 54 01 ff");
        yield return Create("long array", "f0 00 00 00 0d 00 00 00 01 81 00 00 00 00 00 00 00 07");
        yield return Create("timestamp array", "e0 0a 01 83 00 00 01 1d 59 8d 1e a0");
        yield return Create("uuid array", "e0 12 01 98 f2 75 ea 5e 0c 57 4a d7 b1 1a b2 0c 56 3d 3b 71");
        yield return Create("string array", "e0 07 02 a1 01 61 02 62 63");
        yield return Create("symbol array", "e0 0c 02 b3 00 00 00 01 61 00 00 00 01 62");
        yield return Create("array of arrays", "e0 09 02 e0 02 02 41 03 01 54 05");
        yield return Create("array of described values", "e0 07 02 00 53 01 54 05 06");
        yield return Create("value with a numeric descriptor", "00 80 00 00 00 13 70 00 00 04 a1 01 61");
        yield return Create("value with a symbolic descriptor", "00 a3 03 61 3a 62 c1 05 02 a1 01 61 41");

        // At a limit, a small change is enough to exceed it. From 255 bytes on, a list needs the long form.
        foreach (var length in (int[])[254, 255, 256])
        {
            yield return new FuzzInput(
                $"list with {length} bytes",
                Wire.Container(0xd0, 1, [0xa0, (byte)(length - 2), .. new byte[length - 2]]));
        }

        foreach (var kind in (string[])["list", "map", "array", "described", "descriptor", "mixed"])
        {
            yield return new FuzzInput($"{AmqpLimits.MaxDepth} levels ({kind})", Wire.Nest(kind, AmqpLimits.MaxDepth));
        }

        const uint half = AmqpLimits.MaxZeroWidthElements / 2;
        yield return new FuzzInput(
            "as many elements without bytes as allowed",
            Wire.Container(0xd0, 2, [.. Wire.Container(0xf0, half, [0x41]), .. Wire.Container(0xf0, half, [0x43])]));
    }

    public static IEnumerable<FuzzInput> Composites() =>
        PerformativeTests.Cases().Select(create => create()).Select(testCase => Create(testCase.Symbol, testCase.Expected));

    public static IEnumerable<FuzzInput> Messages()
    {
        const string deliveryAnnotations = "00 53 71 c1 05 02 a3 01 64 41";
        const string messageAnnotations = "00 53 72 c1 05 02 a3 01 6d 41";
        const string applicationProperties = "00 53 74 c1 05 02 a1 01 70 41";
        const string data = "00 53 75 a0 02 01 02";
        const string footer = "00 53 78 c1 05 02 a3 01 66 41";
        var header = GetComposite(AmqpDescriptor.Header);
        var properties = GetComposite(AmqpDescriptor.Properties);

        yield return CreateMessage("data", data);
        yield return CreateMessage("two data sections", $"{data} 00 53 75 b0 00 00 00 01 03");
        yield return CreateMessage("sequences", "00 53 76 c0 02 01 41 00 53 76 45");
        yield return CreateMessage("value", "00 53 77 c1 07 02 a1 01 6b a1 01 76");
        yield return Create(
            "another order",
            $"{footer} {data} {deliveryAnnotations} {applicationProperties} {messageAnnotations} {properties} {header}");
        yield return Create("delivery annotations at the end", $"{properties} {data} {deliveryAnnotations}");

        FuzzInput CreateMessage(string name, string body) => Create(
            name,
            $"{header} {deliveryAnnotations} {messageAnnotations} {properties} {applicationProperties} {body} {footer}");
    }

    private static string GetComposite(ulong code) =>
        PerformativeTests.Cases().Select(create => create()).Single(testCase => testCase.Code == code).Expected;

    private static FuzzInput Create(string name, string hex) => new(name, Wire.Bytes(hex));
}

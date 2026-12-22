using System.Buffers;

namespace Route127.Amqp.Tests.Fuzzing;

/// <summary>
/// Reads an input as one value, as one performative or other composite type, and as one message. Each of them must succeed or
/// give <see cref="AmqpDecodeException"/>. Every other exception escapes.
/// </summary>
internal sealed class DecoderTarget
{
    private static readonly Wire.ReadAction[] TypedReads =
    [
        static (ref r) => r.TryReadNull(), static (ref r) => r.ReadBoolean(), static (ref r) => r.ReadByte(),
        static (ref r) => r.ReadUInt16(), static (ref r) => r.ReadUInt32(), static (ref r) => r.ReadUInt64(),
        static (ref r) => r.ReadInt32(), static (ref r) => r.ReadInt64(), static (ref r) => r.ReadWholeNumber(),
        static (ref r) => r.ReadSingle(), static (ref r) => r.ReadDouble(), static (ref r) => r.ReadDecimal(),
        static (ref r) => r.ReadChar(), static (ref r) => r.ReadTimestamp(), static (ref r) => r.ReadGuid(),
        static (ref r) => r.ReadBinary(), static (ref r) => r.ReadUtf8(), static (ref r) => r.ReadSymbol(),
        static (ref r) => r.ReadString(), static (ref r) => r.ReadList(out _), static (ref r) => r.ReadMap(out _),
        static (ref r) => r.ReadArray(out _), static (ref r) => r.ReadDescriptor(), static (ref r) => r.ReadEncodedValue(),
    ];

    private readonly Dictionary<ulong, PerformativeTests.CompositeCase> _composites =
        PerformativeTests.Cases().Select(create => create()).ToDictionary(testCase => (ulong)testCase.Code);

    private readonly Dictionary<string, int> _decoded = [];

    /// <summary>The number of values that were written again and compared.</summary>
    public int RepeatedValues { get; private set; }

    /// <summary>The number of valid values that were not compared, because the library cannot write them.</summary>
    public int SkippedValues { get; private set; }

    /// <summary>The number of inputs that were a message with at least one section.</summary>
    public int Messages { get; private set; }

    /// <summary>For each composite type, how many inputs were decoded. The key is the symbol of its descriptor.</summary>
    public IReadOnlyDictionary<string, int> Composites => _decoded;

    public void Run(byte[] input)
    {
        foreach (var read in TypedReads)
        {
            Wire.GetError(input, read);
        }

        RunValue(input);
        RunComposite(input);
        RunMessage(input);
    }

    private static byte[] Write(Wire.WriteAction write)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        try
        {
            write(ref writer);
            writer.Flush();
        }
        finally
        {
            writer.Dispose();
        }

        return output.WrittenSpan.ToArray();
    }

    private static WireValue ReadValue(byte[] encoded)
    {
        var reader = new AmqpReader(encoded);
        var value = WireValue.Read(ref reader);
        reader.EnsureEnd();
        return value;
    }

    private static void Check(bool condition, string problem)
    {
        if (!condition)
        {
            throw new InvalidOperationException(problem);
        }
    }

    /// <summary>Runs a part of the target that must not fail, so that a decode error does not count as a refusal.</summary>
    private static T MustDecode<T>(string part, Func<T> decode)
    {
        try
        {
            return decode();
        }
        catch (AmqpDecodeException exception)
        {
            throw new InvalidOperationException($"{part} was refused: {exception.Message}", exception);
        }
    }

    private void RunValue(byte[] input)
    {
        if (Wire.Validate(input) is not null)
        {
            return;
        }

        // Skipping checks less than validation, so it cannot refuse more.
        Check(Wire.GetError(input, static (ref r) => r.Skip()) is null, "A valid value could not be skipped");

        WireValue value;
        byte[] encoded;
        try
        {
            value = MustDecode("A valid value", () => ReadValue(input));
            encoded = Write(value.Write);
        }
        catch (UnsupportedValueException)
        {
            SkippedValues++;
            return;
        }

        Check(Wire.Validate(encoded) is null, "A value that was written again is not valid");
        Check(value.IsSameAs(MustDecode("A value that was written again", () => ReadValue(encoded))), "A value changed when it was written again");
        RepeatedValues++;
    }

    private void RunComposite(byte[] input)
    {
        PerformativeTests.CompositeCase? composite;
        byte[] encoded;
        try
        {
            if (!_composites.TryGetValue(AmqpDescriptor.Peek(input).Code, out composite))
            {
                return;
            }

            encoded = Write((ref w) => composite.Recode(input, ref w));
        }
        catch (AmqpDecodeException)
        {
            return;
        }

        // The first writing adds the defaults and picks the shortest constructors. After that, nothing can change.
        var repeated = MustDecode(composite.Symbol, () => Write((ref w) => composite.Recode(encoded, ref w)));
        Check(repeated.AsSpan().SequenceEqual(encoded), $"{composite.Symbol} changed when it was written again");
        _decoded[composite.Symbol] = _decoded.GetValueOrDefault(composite.Symbol) + 1;
    }

    private void RunMessage(byte[] input)
    {
        AmqpMessageLayout layout;
        try
        {
            layout = SectionScanner.Scan(input);
        }
        catch (AmqpDecodeException)
        {
            return;
        }

        var copy = new byte[input.Length];
        var copyLayout = SectionScanner.CopyInOrder(input, layout, copy);
        Check(MustDecode("A message in order", () => SectionScanner.Scan(copy)) == copyLayout, "The layout of a copied message is wrong");

        AmqpSectionRange[] sections =
        [
            layout.Header, layout.DeliveryAnnotations, layout.MessageAnnotations, layout.Properties,
            layout.ApplicationProperties, layout.Body, layout.Footer,
        ];
        Check(sections.Sum(section => section.Length) == input.Length, "The sections do not cover the message");

        // The scanner does not look inside the sections, so each of them can still be refused.
        foreach (var section in sections)
        {
            var bytes = section.Slice(input).ToArray();
            if (bytes.Length > 0 && section != layout.Body)
            {
                RunComposite(bytes);
            }
        }

        foreach (var map in (AmqpSectionRange[])[layout.DeliveryAnnotations, layout.MessageAnnotations, layout.ApplicationProperties, layout.Footer])
        {
            ReadMap(map.Slice(input));
        }

        ReadBody(layout.Body.Slice(input));
        if (input.Length > 0)
        {
            Messages++;
        }
    }

    private static void ReadMap(ReadOnlySpan<byte> section)
    {
        try
        {
            var map = new AmqpMapReader(section);
            while (map.MoveNext())
            {
                map.KeyEquals("k"u8);
                AmqpReader.Validate(map.Value);
            }
        }
        catch (AmqpDecodeException)
        {
            // The scanner checks only the size of a section.
        }
    }

    private static void ReadBody(ReadOnlySpan<byte> body)
    {
        try
        {
            var reader = new AmqpReader(body);
            while (!reader.AtEnd)
            {
                reader.ReadValidatedValue();
            }
        }
        catch (AmqpDecodeException)
        {
            // The scanner checks only the size of a section.
        }
    }
}

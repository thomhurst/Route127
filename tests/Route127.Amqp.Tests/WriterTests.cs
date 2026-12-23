using System.Buffers;
using System.IO.Pipelines;
using Route127.Tests.Shared;

namespace Route127.Amqp.Tests;

public class WriterTests
{
    [Test]
    public async Task Gives_the_same_bytes_for_a_buffer_writer_as_for_a_span()
    {
        static void Write(ref AmqpWriter w)
        {
            w.WriteDescriptor(AmqpDescriptor.AmqpValue);
            var list = w.BeginList();
            for (var i = 0; i < 50; i++)
            {
                w.WriteString(new string('x', i * 20));
                var map = w.BeginMap();
                w.WriteSymbol("key"u8);
                w.WriteInt64Array(new long[i]);
                w.EndMap(map, 1);
            }

            w.EndList(list, 100);
            w.WriteBinary(new byte[1000]);
        }

        var expected = Wire.Write(Write);

        foreach (var chunk in (int[])[1, 100, 4096, 1 << 20])
        {
            var output = new ChunkedOutput(chunk);
            var written = WriteTo(output, Write);
            await Assert.That(Wire.Hex(output.ToArray())).IsEqualTo(expected);
            await Assert.That(written).IsEqualTo(output.ToArray().Length);
        }
    }

    [Test]
    [Arguments(0)]
    [Arguments(255)]
    [Arguments(256)]
    public async Task Reserved_binary_has_the_same_bytes_as_a_written_one(int length)
    {
        var content = Enumerable.Range(0, length).Select(i => (byte)i).ToArray();
        var expected = Wire.Write((ref w) => w.WriteBinary(content));

        await Assert.That(Wire.Write((ref w) => content.CopyTo(w.ReserveBinary(length)))).IsEqualTo(expected);

        var output = new ChunkedOutput(1);
        WriteTo(output, (ref w) => content.CopyTo(w.ReserveBinary(length)));
        await Assert.That(Wire.Hex(output.ToArray())).IsEqualTo(expected);
    }

    [Test]
    public async Task Writes_to_a_pipe()
    {
        var pipe = new Pipe();
        WriteTo(pipe.Writer, static (ref w) =>
        {
            for (var i = 0; i < 1000; i++)
            {
                w.WriteEncoded("\x01\x02\x03"u8);
                w.EndList(w.BeginList(), 0);
            }
        });
        await pipe.Writer.CompleteAsync();
        var result = await pipe.Reader.ReadAtLeastAsync(4000);

        await Assert.That(result.Buffer.Length).IsEqualTo(4000);
        await Assert.That(Wire.Hex(result.Buffer.Slice(3996).ToArray())).IsEqualTo("01 02 03 45");
    }

    [Test]
    public async Task Refuses_to_write_past_the_end_of_a_span()
    {
        await Assert.That(static () =>
        {
            var writer = new AmqpWriter(new byte[8]);
            writer.WriteInt64(long.MaxValue);
        }).Throws<InvalidOperationException>();
    }

    [Test]
    [Arguments(4)]
    [Arguments(5)]
    [Arguments(6)]
    public async Task Writes_an_empty_list_into_a_span_that_has_room_for_it(int size)
    {
        var buffer = new byte[size];
        var written = WriteAccepted(buffer);

        await Assert.That(written).IsEqualTo(AmqpAccepted.Encoded.Length);
        await Assert.That(Wire.Hex(buffer.AsSpan(0, (int)written).ToArray())).IsEqualTo(Wire.Hex(AmqpAccepted.Encoded.ToArray()));

        static long WriteAccepted(byte[] buffer)
        {
            var writer = new AmqpWriter(buffer);
            default(AmqpAccepted).WriteTo(ref writer);
            return writer.BytesWritten;
        }
    }

    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    public async Task Refuses_a_list_that_does_not_fit_into_a_span(int size)
    {
        await Assert.That(() =>
        {
            var writer = new AmqpWriter(new byte[size]);
            var list = writer.BeginList();
            writer.WriteNull();
            writer.EndList(list, 1);
        }).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Refuses_to_flush_an_open_container()
    {
        await Assert.That(static () =>
        {
            var writer = new AmqpWriter(new ArrayBufferWriter<byte>());
            writer.BeginList();
            writer.Flush();
        }).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Drops_output_that_was_not_flushed()
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        writer.WriteNull();
        writer.Dispose();

        await Assert.That(output.WrittenCount).IsEqualTo(0);
    }

    private static long WriteTo(IBufferWriter<byte> output, Wire.WriteAction write)
    {
        var writer = new AmqpWriter(output);
        try
        {
            write(ref writer);
            writer.Flush();
            return writer.BytesWritten;
        }
        finally
        {
            writer.Dispose();
        }
    }

    /// <summary>Gives a new buffer each time, and clears the one before, as a pool could do.</summary>
    /// <summary>The content is beside the output, but all sizes include it.</summary>
    [Test]
    [Arguments(0, 1)]
    [Arguments(3, 200)]
    [Arguments(3, 300)]
    [Arguments(300, 100)]
    [Arguments(10, 100_000)]
    public async Task External_content_gives_the_same_bytes_as_a_written_binary(int before, int length)
    {
        var start = ChunkedContent.CreateBytes(before);
        var rest = ChunkedContent.Split(ChunkedContent.CreateBytes(length), 1000);
        byte[] whole = [.. start, .. rest.ToArray()];

        void Write(ref AmqpWriter w, bool isExternal)
        {
            w.WriteDescriptor(AmqpDescriptor.AmqpValue);
            var outer = w.BeginMap();
            w.WriteString("small");
            w.WriteBinary(new byte[7]);
            w.WriteString("messages");
            var list = w.BeginList();
            for (var i = 0; i < 3; i++)
            {
                // The second one stays small, so a container without external content is between two that have some.
                var entry = w.BeginMap();
                w.WriteString("message");
                if (i == 1)
                {
                    w.WriteBinary(start);
                }
                else if (isExternal)
                {
                    start.CopyTo(w.ReserveBinary(before, rest));
                }
                else
                {
                    // Always in the long form, as external content is.
                    var binary = w.ReserveBinary(Math.Max(256, whole.Length));
                    whole.CopyTo(binary);
                    binary[whole.Length..].Clear();
                }

                w.WriteString("number");
                w.WriteInt64(i);
                w.EndMap(entry, 2);
            }

            w.EndList(list, 3);
            w.EndMap(outer, 2);
        }

        // A shorter binary would have the short form, so the comparison starts where both have the same one.
        if (whole.Length > byte.MaxValue)
        {
            var expected = Wire.Write((ref w) => Write(ref w, isExternal: false));
            foreach (var chunk in (int[])[1, 100, 4096])
            {
                await Assert.That(Wire.Hex(Join(chunk))).IsEqualTo(expected);
            }
        }

        // Always one valid value.
        await Assert.That(Wire.Validate(Join(4096))).IsNull();

        byte[] Join(int chunk)
        {
            var output = new ChunkedOutput(chunk);
            var writer = new AmqpWriter(output);
            Write(ref writer, isExternal: true);
            writer.Flush();
            var written = output.ToArray();
            var result = new List<byte>();
            var position = 0;
            foreach (var external in writer.External)
            {
                result.AddRange(written.AsSpan(position, (int)external.Position - position));
                result.AddRange(external.Content.ToArray());
                position = (int)external.Position;
            }

            result.AddRange(written.AsSpan(position));
            var count = writer.BytesWritten;
            writer.Dispose();

            return count == result.Count ? [.. result] : throw new InvalidOperationException("The writer counts another length.");
        }
    }

    [Test]
    public async Task There_is_no_external_content_without_a_call_for_it()
    {
        var writer = new AmqpWriter(new byte[100]);
        writer.WriteBinary(new byte[10]);

        await Assert.That(writer.External.Count).IsEqualTo(0);
    }

    private sealed class ChunkedOutput(int chunk) : IBufferWriter<byte>
    {
        private readonly List<byte> _written = [];
        private byte[] _current = [];

        public byte[] ToArray() => [.. _written];

        public void Advance(int count)
        {
            _written.AddRange(_current.AsSpan(0, count));
            _current.AsSpan().Fill(0xee);
            _current = [];
        }

        public Memory<byte> GetMemory(int sizeHint = 0)
        {
            _current.AsSpan().Fill(0xee);
            return _current = new byte[Math.Max(sizeHint, chunk)];
        }

        public Span<byte> GetSpan(int sizeHint = 0) => GetMemory(sizeHint).Span;
    }
}

using System.Buffers;
using System.Diagnostics.CodeAnalysis;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.RequestResponse;

/// <summary>
/// A request that is too large for one block, because it carries messages. The messages stay in the chunks in which they arrived, and
/// everything else is copied, so that it can be read like any other request.
/// </summary>
/// <remarks>Only a request to schedule messages carries any. Another one is refused when it does not fit into a block.</remarks>
internal sealed class LargeRequest
{
    private readonly ReceivedChunks _chunks;
    private readonly MemoryBudget _memory;
    private readonly List<ReadOnlySequence<byte>> _messages;
    private readonly byte[] _head;

    private LargeRequest(
        ReceivedChunks chunks, MemoryBudget memory, byte[] head, ReadOnlyMemory<byte> body, List<ReadOnlySequence<byte>> messages)
    {
        _chunks = chunks;
        _memory = memory;
        _head = head;
        _messages = messages;
        Body = body;
    }

    /// <summary>The request with a placeholder for its body.</summary>
    public ReadOnlySpan<byte> Head => _head;

    /// <summary>The value of the body, with an empty binary for each message. Empty when it is not an <c>amqp-value</c>.</summary>
    public ReadOnlyMemory<byte> Body { get; }

    /// <summary>Separates the messages from the rest.</summary>
    /// <param name="chunks">The request.</param>
    /// <param name="memory">The budget that counts it.</param>
    /// <param name="maxMessages">The most messages that are separated. The operation refuses a request with more.</param>
    /// <param name="request">The parts.</param>
    /// <returns>False when the request without its messages is larger than a block.</returns>
    /// <exception cref="AmqpDecodeException">The request is not valid AMQP.</exception>
    public static bool TryRead(ReceivedChunks chunks, MemoryBudget memory, int maxMessages, [NotNullWhen(true)] out LargeRequest? request)
    {
        request = null;
        byte[] head;
        ReadOnlySequence<byte> section;
        var buffer = ArrayPool<byte>.Shared.Rent(MessageDecoder.MaxHeadSize);
        try
        {
            if (!SectionExtractor.TryExtract(chunks.Content, buffer.AsSpan(0, MessageDecoder.MaxHeadSize), out var length, out section))
            {
                return false;
            }

            head = buffer.AsSpan(0, length).ToArray();
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        var messages = new List<ReadOnlySequence<byte>>();
        ReadOnlyMemory<byte> body = default;
        if (SectionScanner.Scan(head).BodyKind == AmqpBodyKind.Value)
        {
            var copy = new BodyCopy(messages, maxMessages);
            if (!copy.TryCopy(section, out body))
            {
                return false;
            }
        }

        request = new LargeRequest(chunks, memory, head, body, messages);
        return true;
    }

    /// <summary>Returns the message of an entry, or empty when the entry has none.</summary>
    public ReadOnlySequence<byte> GetMessage(int index) => index < _messages.Count ? _messages[index] : default;

    /// <summary>
    /// Makes the caller the holder of the chunks of these messages, before it sends them. Called at most once, and followed by
    /// <see cref="EndReceive"/>.
    /// </summary>
    public void BeginReceive(ReadOnlySpan<EnqueueItem> items) => MessageChunks.BeginReceive(items, _memory, _chunks.TakeOver());

    /// <inheritdoc cref="MessageChunks.EndReceive"/>
    public void EndReceive(ReadOnlySpan<EnqueueItem> items) => MessageChunks.EndReceive(items, _memory);

    /// <summary>Copies the body of a request without the messages at <c>messages[i].message</c>.</summary>
    private readonly ref struct BodyCopy(List<ReadOnlySequence<byte>> messages, int maxMessages)
    {
        private readonly ArrayBufferWriter<byte> _output = new();

        public bool TryCopy(in ReadOnlySequence<byte> section, out ReadOnlyMemory<byte> body)
        {
            body = default;
            var reader = new SequenceReader<byte>(section);

            // The descriptor. The value follows it.
            reader.Advance(1);
            AmqpSequence.Skip(ref reader);
            var writer = new AmqpWriter(_output);
            try
            {
                if (!(AmqpSequence.PeekType(reader) == AmqpType.Map
                    ? TryCopyMap(ref writer, ref reader, isEntry: false, out _)
                    : TryCopyValue(ref writer, ref reader)))
                {
                    return false;
                }

                writer.Flush();
            }
            finally
            {
                writer.Dispose();
            }

            body = _output.WrittenMemory;
            return true;
        }

        /// <summary>Copies a map: the body, or an entry of its list.</summary>
        private bool TryCopyMap(
            ref AmqpWriter writer, ref SequenceReader<byte> reader, bool isEntry, out ReadOnlySequence<byte> message)
        {
            message = default;
            var pairs = new SequenceReader<byte>(AmqpSequence.ReadContent(ref reader, out var count));
            if (count % 2 != 0)
            {
                throw new AmqpDecodeException("A map has a key without a value.");
            }

            var isFound = false;
            var map = writer.BeginMap();
            for (var i = 0; i < count / 2; i++)
            {
                var isName = IsName(pairs, isEntry ? "message"u8 : "messages"u8) && !isFound;
                if (!TryCopyValue(ref writer, ref pairs))
                {
                    return false;
                }

                var type = AmqpSequence.PeekType(pairs);
                if (isName && isEntry && type == AmqpType.Binary)
                {
                    // Only the first one counts, as in any other map.
                    isFound = true;
                    message = AmqpSequence.ReadContent(ref pairs, out _);
                    writer.WriteBinary(default(ReadOnlySpan<byte>));
                }
                else if (isName && !isEntry && type == AmqpType.List)
                {
                    isFound = true;
                    if (!TryCopyEntries(ref writer, ref pairs))
                    {
                        return false;
                    }
                }
                else if (!TryCopyValue(ref writer, ref pairs))
                {
                    return false;
                }
            }

            CheckEnd(pairs);
            writer.EndMap(map, count / 2);
            return writer.BytesWritten <= LinkAttachResult.LargestMaxBlockSize;
        }

        private bool TryCopyEntries(ref AmqpWriter writer, ref SequenceReader<byte> reader)
        {
            var entries = new SequenceReader<byte>(AmqpSequence.ReadContent(ref reader, out var count));
            var list = writer.BeginList();
            for (var i = 0; i < count; i++)
            {
                ReadOnlySequence<byte> message = default;
                var isCopied = AmqpSequence.PeekType(entries) == AmqpType.Map
                    ? TryCopyMap(ref writer, ref entries, isEntry: true, out message)
                    : TryCopyValue(ref writer, ref entries);
                if (!isCopied)
                {
                    return false;
                }

                if (i < maxMessages)
                {
                    messages.Add(message);
                }
            }

            CheckEnd(entries);
            writer.EndList(list, count);
            return true;
        }

        private static bool TryCopyValue(ref AmqpWriter writer, ref SequenceReader<byte> reader)
        {
            var value = AmqpSequence.ReadEncoded(ref reader);
            if (value.Length > LinkAttachResult.LargestMaxBlockSize - writer.BytesWritten)
            {
                return false;
            }

            foreach (var part in value)
            {
                writer.WriteEncoded(part.Span);
            }

            return true;
        }

        private static bool IsName(SequenceReader<byte> reader, ReadOnlySpan<byte> name)
        {
            // The longest header of a name.
            const int MaxHeader = 5;
            var key = AmqpSequence.ReadEncoded(ref reader);
            if (key.Length > MaxHeader + name.Length)
            {
                return false;
            }

            Span<byte> buffer = stackalloc byte[MaxHeader + 8];
            key.CopyTo(buffer);
            var value = new AmqpReader(buffer[..(int)key.Length]);
            return value.PeekType() is AmqpType.String or AmqpType.Symbol && value.ReadUtf8().SequenceEqual(name);
        }

        private static void CheckEnd(in SequenceReader<byte> reader)
        {
            if (!reader.End)
            {
                throw new AmqpDecodeException("The elements do not fill the size of their container.");
            }
        }
    }
}

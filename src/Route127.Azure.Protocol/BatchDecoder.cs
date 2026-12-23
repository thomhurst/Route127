using System.Buffers;
using Route127.Amqp;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

/// <summary>Turns the envelope of a batch into the messages that the broker stores.</summary>
/// <remarks>
/// The envelope is an AMQP message with one data section for each message of the batch. The binary value of the section is a
/// complete encoded message. Clients copy other sections of the envelope from the first message, so their values are ignored.
/// Those sections must still be valid AMQP.
/// </remarks>
internal static class BatchDecoder
{
    /// <summary>The message format of a transfer that carries a batch.</summary>
    /// <remarks>https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/AmqpConstants.cs#L96-L100</remarks>
    public const uint MessageFormat = 0x80013700;

    /// <summary>Decodes every message of a batch, or none.</summary>
    /// <param name="envelope">The payload of the transfer. Not used after the call returns.</param>
    /// <param name="batch">The messages in order. The caller must dispose it. Empty when the call fails.</param>
    /// <param name="error">The first reason why the batch cannot be decoded.</param>
    /// <returns>False when the batch cannot be decoded.</returns>
    public static bool TryDecode(ReadOnlySpan<byte> envelope, out DecodedBatch batch, out MessageDecodeError error)
    {
        batch = default;
        ReadOnlySpan<byte> body;
        int count;
        try
        {
            var layout = SectionScanner.Scan(envelope);
            ValidateSection(layout.Header.Slice(envelope));
            ValidateSection(layout.DeliveryAnnotations.Slice(envelope));
            ValidateSection(layout.MessageAnnotations.Slice(envelope));
            ValidateSection(layout.Properties.Slice(envelope));
            ValidateSection(layout.ApplicationProperties.Slice(envelope));
            ValidateSection(layout.Footer.Slice(envelope));
            if (layout.BodyKind != AmqpBodyKind.Data)
            {
                error = MessageDecodeError.EmptyBatch();
                return false;
            }

            body = layout.Body.Slice(envelope);
            count = CountSections(body);
        }
        catch (AmqpDecodeException exception)
        {
            error = MessageDecodeError.InvalidAmqp(exception.Message);
            return false;
        }

        var items = ArrayPool<EnqueueItem>.Shared.Rent(count);
        var decoded = new DecodedBatch(items, count);
        var sections = new AmqpReader(body);
        for (var i = 0; i < count; i++)
        {
            // The scanner has checked the type and size of each section, so only the message inside can be invalid.
            sections.ReadDescriptor();
            if (!MessageDecoder.TryDecode(sections.ReadBinary(), addMissingId: true, out items[i], out error))
            {
                decoded.Dispose();
                return false;
            }
        }

        batch = decoded;
        error = default;
        return true;
    }

    /// <summary>Checks everything inside a section, which the scanner does not do. The section can be absent.</summary>
    private static void ValidateSection(ReadOnlySpan<byte> section)
    {
        if (!section.IsEmpty)
        {
            AmqpReader.Validate(section);
        }
    }

    /// <summary>Counts the sections that are really there, so that memory use follows the size of the envelope.</summary>
    private static int CountSections(ReadOnlySpan<byte> body)
    {
        var count = 0;
        var sections = new AmqpReader(body);
        while (!sections.AtEnd)
        {
            sections.Skip();
            count++;
        }

        return count;
    }
}

/// <summary>The messages of a batch, in a pooled array. Valid until it is disposed.</summary>
internal ref struct DecodedBatch
{
    private readonly int _count;
    private EnqueueItem[]? _items;

    /// <summary>Takes ownership of an array from the shared pool.</summary>
    public DecodedBatch(EnqueueItem[] items, int count)
    {
        _items = items;
        _count = count;
    }

    /// <summary>The messages in the order of the envelope.</summary>
    public readonly ReadOnlySpan<EnqueueItem> Items => _items.AsSpan(0, _items is null ? 0 : _count);

    /// <summary>Returns the array to the pool, without references that would keep messages alive.</summary>
    public void Dispose()
    {
        if (_items is { } items)
        {
            _items = null;
            items.AsSpan(0, _count).Clear();
            ArrayPool<EnqueueItem>.Shared.Return(items);
        }
    }
}

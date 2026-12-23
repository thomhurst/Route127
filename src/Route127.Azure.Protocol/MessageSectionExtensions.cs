using Route127.Azure.Broker;

namespace Route127.Azure.Protocol;

internal static class MessageSectionExtensions
{
    /// <summary>
    /// Returns the bytes of a section, including its descriptor. Empty when the message does not have it. Not for the body and footer
    /// of a message with <see cref="EncodedMessage.Chunks"/>.
    /// </summary>
    public static ReadOnlySpan<byte> GetSection(this EncodedMessage message, SectionRange range) =>
        message.Bytes.Span.Slice(range.Offset, range.Length);
}

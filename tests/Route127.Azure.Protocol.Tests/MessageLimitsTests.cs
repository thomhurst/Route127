using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class MessageLimitsTests
{
    private const int MessageIdField = 0;
    private const int GroupIdField = 10;

    [Test]
    [Arguments("message id")]
    [Arguments("session id")]
    [Arguments("partition key")]
    public async Task An_identifier_can_have_128_characters(string name)
    {
        // Two bytes in UTF-8, but one character.
        await Assert.That(GetError(WithIdentifier(name, Text(new string('é', 128))))).IsEqualTo(default);
        await Assert.That(GetError(WithIdentifier(name, Text(new string('é', 129))))).IsEqualTo(MessageDecodeError.Refused(
            BrokerErrorCode.ArgumentOutOfRange, $"The {name} is longer than 128 characters."));
    }

    [Test]
    public async Task A_binary_message_id_can_have_128_bytes()
    {
        await Assert.That(GetError(Properties((MessageIdField, Binary(128))))).IsEqualTo(default);
        await Assert.That(GetError(Properties((MessageIdField, Binary(129)))).Code).IsEqualTo(BrokerErrorCode.ArgumentOutOfRange);

        static string Binary(int length) => Wire.Write((ref AmqpWriter writer) => writer.WriteBinary(new byte[length]));
    }

    [Test]
    [Arguments("a", "a", true)]
    [Arguments("a", null, true)]
    [Arguments(null, "a", true)]
    [Arguments("a", "A", false)]
    [Arguments("", "a", false)]
    public async Task The_partition_key_must_be_equal_to_the_session_id(string? sessionId, string? partitionKey, bool isAccepted)
    {
        var error = GetError(
            Annotations(("x-opt-partition-key", partitionKey is null ? "40" : Text(partitionKey))),
            Properties((GroupIdField, sessionId is null ? "40" : Text(sessionId))));

        await Assert.That(error.Kind).IsEqualTo(isAccepted ? MessageDecodeErrorKind.None : MessageDecodeErrorKind.Refused);
        await Assert.That(error.Code).IsEqualTo(isAccepted ? BrokerErrorCode.None : BrokerErrorCode.NotAllowed);
    }

    [Test]
    [Arguments(AmqpDescriptor.DeliveryAnnotations, MessageLimits.MaxAnnotations)]
    [Arguments(AmqpDescriptor.MessageAnnotations, MessageLimits.MaxAnnotations)]
    [Arguments(AmqpDescriptor.ApplicationProperties, MessageLimits.MaxApplicationProperties)]
    public async Task The_number_of_entries_is_limited(ulong descriptor, int limit)
    {
        await Assert.That(GetError(ManyPairs(descriptor, limit))).IsEqualTo(default);

        var error = GetError(ManyPairs(descriptor, limit + 1));
        await Assert.That(error.Kind).IsEqualTo(MessageDecodeErrorKind.Refused);
        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.InvalidArgument);
    }

    [Test]
    public async Task More_entries_than_the_codec_reads_are_invalid_AMQP()
    {
        await Assert.That(GetError(ManyPairs(AmqpDescriptor.ApplicationProperties, MessageLimits.MaxPairs + 1)).Kind)
            .IsEqualTo(MessageDecodeErrorKind.InvalidAmqp);
    }

    [Test]
    public async Task Invalid_AMQP_is_reported_before_a_limit()
    {
        var error = GetError(Properties((MessageIdField, Text(new string('a', 129)))), Wire.Bytes("00 53 74 c1 06 02 a1 01 61 a1 05"));

        await Assert.That(error.Kind).IsEqualTo(MessageDecodeErrorKind.InvalidAmqp);
    }

    [Test]
    public async Task A_message_with_the_most_entries_can_be_delivered_changed_dead_lettered_and_read_again()
    {
        var sent = Decode(
            ManyPairs(AmqpDescriptor.MessageAnnotations, MessageLimits.MaxAnnotations),
            ManyPairs(AmqpDescriptor.ApplicationProperties, MessageLimits.MaxApplicationProperties)).Message;
        await CheckDelivery(sent);

        // The most that a rule with an action adds, including the property with its name.
        var action = Enumerable.Range(0, MessageRewriter.MaxAddedApplicationProperties)
            .Select(i => Set($"action{i}", PropertyValue.FromInt64(i)))
            .Append(Set("PartitionKey", PropertyValue.FromString("pk"), isSystem: true))
            .Append(Set("ScheduledEnqueueTimeUtc", PropertyValue.FromDateTime(DateTimeOffset.UnixEpoch), isSystem: true))
            .ToArray();
        var deadLettered = Rewrite(Rewrite(sent, action),
        [
            Set("DeadLetterReason", PropertyValue.FromString("reason")),
            Set("DeadLetterErrorDescription", PropertyValue.FromString("description")),
        ]);
        await CheckDelivery(deadLettered);

        // The room that is left is exactly what was reserved.
        await Assert.That(new AmqpMapReader(deadLettered.GetSection(deadLettered.Sections.ApplicationProperties)).Count)
            .IsEqualTo(MessageLimits.MaxPairs);
        var reader = new MessagePropertyReaderFactory().Create(deadLettered);
        await Assert.That(reader.TryGetUser("DeadLetterReason", out var reason)).IsTrue();
        await Assert.That(reason).IsEqualTo(PropertyValue.FromString("reason"));

        static PropertyChange Set(string name, PropertyValue value, bool isSystem = false) => new(name, isSystem, IsRemoval: false, value);
    }

    /// <summary>Encodes a delivery with every annotation of the broker, and reads it as a client does.</summary>
    private static async Task CheckDelivery(EncodedMessage message)
    {
        var delivery = new OutgoingDelivery { Message = message, LockToken = Guid.NewGuid(), DeadLetterSource = "orders" };
        var prefix = new byte[MessageEncoder.GetMaxPrefixLength(delivery)];
        var length = MessageEncoder.WritePrefix(delivery, prefix);
        byte[] bytes = [.. prefix.AsSpan(0, length), .. MessageEncoder.GetPayload(delivery).Span];

        var layout = SectionScanner.Scan(bytes);
        await Assert.That(Wire.Validate(layout.MessageAnnotations.Slice(bytes).ToArray())).IsNull();
        await Assert.That(Wire.Validate(layout.ApplicationProperties.Slice(bytes).ToArray())).IsNull();
        await Assert.That(new AmqpMapReader(layout.MessageAnnotations.Slice(bytes)).Count)
            .IsEqualTo(new AmqpMapReader(message.GetSection(message.Sections.MessageAnnotations)).Count + MessageEncoder.MaxAddedAnnotations);
    }

    private static byte[] WithIdentifier(string name, string encoded) => name switch
    {
        "message id" => Properties((MessageIdField, encoded)),
        "session id" => Properties((GroupIdField, encoded)),
        _ => Annotations(("x-opt-partition-key", encoded)),
    };
}

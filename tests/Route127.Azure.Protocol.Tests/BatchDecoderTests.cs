using System.Globalization;
using System.Runtime.InteropServices;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Tests.Shared;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class BatchDecoderTests
{
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(1000)]
    public async Task Gives_every_message_in_order_with_its_own_values(int count)
    {
        var messages = Enumerable.Range(0, count).Select(CreateMessage).ToArray();

        var items = DecodeBatch(messages.Select(message => BatchEntry(message)).ToArray());

        var expected = messages.Select((message, i) => (
            Wire.Hex(message),
            new SendOptions { MessageId = $"id{i}", SessionId = $"session{i}", PartitionKey = $"session{i}" }));
        await Assert.That(items.Length).IsEqualTo(count);
        await Assert.That(items.Select(item => (Wire.Hex(item.Message.Bytes.Span), item.Options)).SequenceEqual(expected)).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Reads_both_forms_of_a_binary(bool hasLongSize)
    {
        var message = CreateMessage(7);

        var items = DecodeBatch(BatchEntry(message, hasLongSize), BatchEntry(message, !hasLongSize));

        await Assert.That(items.Length).IsEqualTo(2);
        await Assert.That(items[0].Options.MessageId).IsEqualTo("id7");
        await Assert.That(Wire.Hex(items[1].Message.Bytes.Span)).IsEqualTo(Wire.Hex(message));
    }

    [Test]
    public async Task Only_messages_without_an_id_get_a_new_one()
    {
        var items = DecodeBatch(BatchEntry(Wire.Bytes(Data)), BatchEntry(CreateMessage(7)), BatchEntry(Wire.Bytes(Data)));

        var ids = items.Select(item => ReadId(item.Message)).ToArray();
        await Assert.That(ids[1]).IsEqualTo("id7");
        await Assert.That(ids).DoesNotContain((string?)null);
        await Assert.That(ids.Distinct().Count()).IsEqualTo(3);
    }

    [Test]
    [Arguments("", DisplayName = "No sections")]
    [Arguments("00 53 73 c0 05 01 a1 02 69 64", DisplayName = "Properties only")]
    [Arguments("00 53 77 a0 02 01 02", DisplayName = "A value instead of data")]
    [Arguments("00 53 76 45", DisplayName = "A sequence instead of data")]
    public async Task An_envelope_without_data_is_an_empty_batch(string hex)
    {
        await Assert.That(GetBatchError(Wire.Bytes(hex))).IsEqualTo(new MessageDecodeError(
            MessageDecodeErrorKind.EmptyBatch, BrokerErrorCode.InvalidArgument, "The batch contains no messages."));
    }

    [Test]
    public async Task A_damaged_message_in_the_middle_refuses_the_batch()
    {
        var good = BatchEntry(CreateMessage(1));

        var error = GetBatchError(Join(good, BatchEntry(Wire.Bytes("00 53 75 a0 05 01")), good));

        await Assert.That(error.Kind).IsEqualTo(MessageDecodeErrorKind.InvalidAmqp);
        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.InvalidArgument);
    }

    [Test]
    public async Task A_message_above_a_limit_refuses_the_batch()
    {
        var good = BatchEntry(CreateMessage(1));

        var error = GetBatchError(Join(good, BatchEntry(Properties((0, Text(new string('a', 129))))), good));

        await Assert.That(error.Kind).IsEqualTo(MessageDecodeErrorKind.Refused);
        await Assert.That(error.Code).IsEqualTo(BrokerErrorCode.ArgumentOutOfRange);
    }

    [Test]
    public async Task A_damaged_envelope_is_invalid_AMQP()
    {
        var error = GetBatchError(Join(BatchEntry(CreateMessage(1)), Wire.Bytes("00 53 75 a0 05 01")));

        await Assert.That(error.Kind).IsEqualTo(MessageDecodeErrorKind.InvalidAmqp);
    }

    // The type and size of each section are correct, but it contains the byte ff, which is not a format code.
    [Test]
    [Arguments("00 53 70 c0 02 01 ff", DisplayName = "Header")]
    [Arguments("00 53 71 c1 04 02 a3 00 ff", DisplayName = "Delivery annotations")]
    [Arguments("00 53 72 c1 04 02 a3 00 ff", DisplayName = "Message annotations")]
    [Arguments("00 53 73 c0 02 01 ff", DisplayName = "Properties")]
    [Arguments("00 53 74 c1 04 02 a1 00 ff", DisplayName = "Application properties")]
    [Arguments("00 53 78 c1 04 02 a3 00 ff", DisplayName = "Footer")]
    public async Task An_envelope_with_a_damaged_section_is_invalid_AMQP(string hex)
    {
        var section = Wire.Bytes(hex);
        var entry = BatchEntry(CreateMessage(1));

        await Assert.That(GetBatchError(Join(section, entry)).Kind).IsEqualTo(MessageDecodeErrorKind.InvalidAmqp);
        await Assert.That(GetBatchError(Join(entry, section)).Kind).IsEqualTo(MessageDecodeErrorKind.InvalidAmqp);

        // Invalid AMQP is reported before the missing messages.
        await Assert.That(GetBatchError(section).Kind).IsEqualTo(MessageDecodeErrorKind.InvalidAmqp);
    }

    // .NET copies the message id, session id and partition keys of the first message. Go copies all properties.
    [Test]
    public async Task Ignores_the_values_of_the_envelope()
    {
        var plain = Join(Properties((0, Text("inner"))), Wire.Bytes(Data));
        byte[][] envelope =
        [
            Wire.Bytes("00 53 70 c0 05 03 40 40 52 05"),
            Annotations(("x-opt-partition-key", Text("other")), ("x-custom", "41")),

            // The limits do not apply to the envelope either.
            Properties((0, Text(new string('a', 129))), (10, Text("envelope"))),
            ApplicationProperties(("a", Number(1))),
            BatchEntry(plain),
            BatchEntry(CreateMessage(2)),
        ];

        var items = DecodeBatch(envelope);

        await Assert.That(items[0].Options).IsEqualTo(new SendOptions { MessageId = "inner" });
        await Assert.That(Wire.Hex(items[0].Message.Bytes.Span)).IsEqualTo(Wire.Hex(plain));
        await Assert.That(items[1].Options.SessionId).IsEqualTo("session2");
    }

    [Test]
    public async Task A_message_that_looks_like_a_batch_is_an_ordinary_message()
    {
        var inner = Join(BatchEntry(CreateMessage(1)), BatchEntry(CreateMessage(2)));

        var items = DecodeBatch(BatchEntry(inner));

        await Assert.That(items.Length).IsEqualTo(1);
        await Assert.That(Hex(items[0].Message, items[0].Message.Sections.Body)).IsEqualTo(Wire.Hex(inner));
    }

    [Test]
    public async Task Does_not_refer_to_the_envelope()
    {
        var message = CreateMessage(1);
        var envelope = Join(BatchEntry(message), BatchEntry(message));

        BatchDecoder.TryDecode(envelope, out var batch, out _);
        var items = batch.Items.ToArray();
        batch.Dispose();
        envelope.AsSpan().Fill(0xff);

        foreach (var item in items)
        {
            await Assert.That(Wire.Hex(item.Message.Bytes.Span)).IsEqualTo(Wire.Hex(message));

            // The array has the exact size, so a stored message keeps nothing else alive.
            MemoryMarshal.TryGetArray(item.Message.Bytes, out var array);
            await Assert.That(array.Array!.Length).IsEqualTo(message.Length);
        }
    }

    [Test]
    public async Task A_disposed_batch_has_no_items()
    {
        BatchDecoder.TryDecode(BatchEntry(CreateMessage(1)), out var batch, out _);
        batch.Dispose();
        batch.Dispose();
        var count = batch.Items.Length;

        await Assert.That(count).IsEqualTo(0);
    }

    // The provisional target of https://github.com/thomhurst/Route127/issues/17 is the payload and 200 bytes for each message.
    [Test]
    [Arguments(1)]
    [Arguments(10)]
    [Arguments(100)]
    public async Task Allocates_little_more_than_the_messages(int count)
    {
        var body = Join(Wire.Bytes("00 53 75 b0 00 00 04 00"), new byte[1024]);
        var message = Join(Properties((0, Text(new string('a', 32)))), body);
        var envelope = Join([.. Enumerable.Repeat(BatchEntry(message), count)]);

        // Measure returns the bytes of 1,000 calls.
        var perMessage = Allocations.Measure(() => Decode(envelope)) / (1000 * count);

        await Assert.That(perMessage).IsLessThanOrEqualTo(message.Length + 200);

        static void Decode(byte[] envelope)
        {
            BatchDecoder.TryDecode(envelope, out var batch, out _);
            batch.Dispose();
        }
    }

    private static byte[] CreateMessage(int number)
    {
        var text = number.ToString(CultureInfo.InvariantCulture);
        return Join(
            Annotations(("x-opt-partition-key", Text("session" + text)), ("x-number", Number(number))),
            Properties((0, Text("id" + text)), (10, Text("session" + text))),
            Wire.Bytes(Data));
    }

    private static EnqueueItem[] DecodeBatch(params byte[][] sections)
    {
        if (!BatchDecoder.TryDecode(Join(sections), out var batch, out var error))
        {
            throw new InvalidOperationException(error.Text);
        }

        using (batch)
        {
            return batch.Items.ToArray();
        }
    }

    /// <summary>Returns the error of a batch, and checks that it gives no items.</summary>
    private static MessageDecodeError GetBatchError(byte[] envelope)
    {
        if (BatchDecoder.TryDecode(envelope, out var batch, out var error) || !batch.Items.IsEmpty)
        {
            throw new InvalidOperationException("The batch gave items.");
        }

        return error;
    }
}

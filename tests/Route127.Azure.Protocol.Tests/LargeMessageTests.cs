using System.Buffers;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Testing;
using Route127.Tests.Shared;
using static Route127.Azure.Protocol.Tests.ManagementFixture;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Messages whose body is in chunks. Most tests compare them with the same message in one block.</summary>
public class LargeMessageTests
{
    private const string Peek = "com.microsoft:peek-message";
    private const string Receive = "com.microsoft:receive-by-sequence-number";
    private const string StringFooter = "00 53 78 c1 05 02 a1 01 66 41";
    private const int HugeLength = 100_000_000;

    private static readonly PropertyChange[] Changes =
    [
        new("a", IsSystem: false, IsRemoval: false, PropertyValue.FromString(new string('x', 300))),
        new("new", IsSystem: false, IsRemoval: false, PropertyValue.FromInt64(7)),
        new("Label", IsSystem: true, IsRemoval: false, PropertyValue.FromString("label")),
        new("PartitionKey", IsSystem: true, IsRemoval: false, PropertyValue.FromString("key")),
    ];

    /// <summary>The sections before the body, with some that the decoder changes.</summary>
    private static readonly byte[][] Head =
    [
        Wire.Bytes("00 53 70 c0 08 03 41 40 70 00 01 86 a0"),
        DeliveryAnnotations(("x-opt-lock-token", "98 00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff"), ("x-own", "41")),
        Annotations(("x-opt-sequence-number", "55 01"), ("x-custom", Text("value"))),
        Properties((3, Text("subject"))),
        ApplicationProperties(("a", Number(1)), ("A", Number(2)), ("b", Text("text"))),
    ];

    /// <summary>Every border between two sections or values, and each position beside it.</summary>
    public static IEnumerable<int> ChunkEnds()
    {
        var message = CreateMessage();
        var layout = SectionScanner.Scan(message);
        int[] borders =
        [
            layout.DeliveryAnnotations.Offset, layout.MessageAnnotations.Offset, layout.Properties.Offset,
            layout.ApplicationProperties.Offset,

            // The first value of the application properties: behind its key, and at its end.
            layout.ApplicationProperties.Offset + 8, layout.ApplicationProperties.Offset + 10,
            layout.Body.Offset,

            // The code of the value, its size, and its first byte.
            layout.Body.Offset + 3, layout.Body.Offset + 4, layout.Body.Offset + 8,
            layout.Footer.Offset, layout.Footer.Offset + 3, layout.Footer.Offset + 5, message.Length,
        ];

        return borders.SelectMany(border => new[] { border - 1, border, border + 1 }).Where(end => end <= message.Length).Distinct();
    }

    [Test]
    [MethodDataSource(nameof(ChunkEnds))]
    public async Task Decode_encode_and_rewrite_give_the_same_bytes_as_with_one_block(int chunkEnd)
    {
        var bytes = CreateMessage();
        var expected = DecodeWithId(bytes);

        // The chunks after the border, and then those before it, have the size that a large message will really have.
        foreach (var firstSize in (int[])[chunkEnd, ((chunkEnd - 1) % ChunkedContent.ChunkSize) + 1])
        {
            var actual = DecodeChunks(ChunkedContent.Split(bytes, firstSize, ChunkedContent.ChunkSize), addMissingId: true);

            await Assert.That(actual.Message.Chunks).IsNotNull();
            await Assert.That(actual.Options with { MessageId = null }).IsEqualTo(expected.Options with { MessageId = null });
            await AssertSameAsync(WithoutId(actual.Message), WithoutId(expected.Message));
            await AssertSameAsync(Rewrite(WithoutId(actual.Message), Changes), Rewrite(WithoutId(expected.Message), Changes));
        }

        // A generated id differs between the two.
        static EncodedMessage WithoutId(EncodedMessage message) =>
            Rewrite(message, [new PropertyChange("MessageId", IsSystem: true, IsRemoval: true, default)]);
    }

    [Test]
    public async Task Bodies_of_every_kind_stay_in_their_chunks()
    {
        var sequence = Wire.Bytes("00 53 76 c0 02 01 41");
        byte[] value = [0x00, 0x53, 0x77, .. CreateBody(MessageDecoder.MaxBlockSize)[3..]];
        byte[][][] bodies =
        [
            [CreateBody(MessageDecoder.MaxBlockSize)],
            [.. Enumerable.Repeat(CreateBody(300_000), 5)],
            [.. Enumerable.Repeat(CreateBody(100), 12_000)],
            [.. Enumerable.Repeat(sequence, 200_000)],
            [value],
        ];

        foreach (var body in bodies)
        {
            var bytes = Join([.. Head, .. body, Wire.Bytes(StringFooter)]);
            var message = DecodeChunks(ChunkedContent.Split(bytes, ChunkedContent.ChunkSize)).Message;

            await Assert.That(message.Chunks).IsNotNull();
            await AssertSameAsync(message, Decode(bytes).Message);
        }
    }

    [Test]
    public async Task Only_a_message_above_the_limit_has_chunks()
    {
        var overhead = CreateBody(1000).Length - 1000;
        var largest = CreateBody(MessageDecoder.MaxBlockSize - overhead);
        var larger = CreateBody(MessageDecoder.MaxBlockSize - overhead + 1);

        await Assert.That(DecodeChunks(ChunkedContent.Split(largest, ChunkedContent.ChunkSize)).Message.Chunks).IsNull();
        await Assert.That(DecodeChunks(new ReadOnlySequence<byte>(largest)).Message.Chunks).IsNull();
        await Assert.That(DecodeChunks(ChunkedContent.Split(larger, ChunkedContent.ChunkSize)).Message.Chunks).IsNotNull();
        await Assert.That(DecodeChunks(new ReadOnlySequence<byte>(larger)).Message.Chunks).IsNotNull();
        await AssertSameAsync(
            DecodeChunks(ChunkedContent.Split(largest, ChunkedContent.ChunkSize)).Message, Decode(largest).Message);
    }

    [Test]
    [Arguments(0, true)]
    [Arguments(1, false)]
    public async Task The_sections_beside_the_body_have_a_limit(int excess, bool isAccepted)
    {
        var body = CreateBody(MessageDecoder.MaxBlockSize);

        // The body has a placeholder of five bytes there.
        var room = MessageDecoder.MaxHeadSize - 5 + excess;
        var overhead = Annotations(("x", Text(new string('a', 1000)))).Length - 1000;
        var annotations = Annotations(("x", Text(new string('a', room - overhead))));

        var isDecoded = MessageDecoder.TryDecode(
            ChunkedContent.Split(Join(annotations, body), ChunkedContent.ChunkSize), addMissingId: false, out _, out var error);

        await Assert.That(isDecoded).IsEqualTo(isAccepted);
        await Assert.That(error.Code).IsEqualTo(isAccepted ? default : BrokerErrorCode.MessageSizeExceeded);
    }

    [Test]
    public async Task A_message_that_is_wrong_has_the_same_error_as_in_one_block()
    {
        var body = CreateBody(MessageDecoder.MaxBlockSize);
        byte[][] messages =
        [
            body[..^1],
            Join(body, Wire.Bytes("00 53 77 40")),
            Join(body, Wire.Bytes("00 53 79 40")),
            Join(body, body[..2]),
            Join(Properties(), body, Properties()),
            Join(Properties((0, "42")), body),
            Join(Properties((0, Text(new string('i', 129)))), body),
        ];

        foreach (var message in messages)
        {
            var isDecoded = MessageDecoder.TryDecode(
                ChunkedContent.Split(message, ChunkedContent.ChunkSize), addMissingId: false, out _, out var error);

            await Assert.That(isDecoded).IsFalse();
            await Assert.That(error).IsEqualTo(GetError(message));
        }
    }

    [Test]
    public async Task A_changed_message_shares_the_chunks()
    {
        var original = DecodeChunks(ChunkedContent.Split(CreateMessage(), ChunkedContent.ChunkSize)).Message;

        await Assert.That(Rewrite(original, Changes).Chunks).IsSameReferenceAs(original.Chunks);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task A_delivery_has_the_same_bytes_as_with_one_block(bool expires)
    {
        var bytes = CreateMessage();
        var expected = Deliver(Decode(bytes).Message);
        var actual = Deliver(DecodeChunks(ChunkedContent.Split(bytes, ChunkedContent.ChunkSize)).Message);

        await Assert.That(actual.AsSpan().SequenceEqual(expected)).IsTrue();

        byte[] Deliver(EncodedMessage message)
        {
            var fixture = new EntityLinkFixture();
            var receiver = fixture.OpenReceiver();
            fixture.Queue.Consumers.Single().Deliver(CreateDelivery(1, message) with
            {
                LockToken = new Guid("00112233-4455-6677-8899-aabbccddeeff"),
                ExpiresAt = expires ? DateTimeOffset.UnixEpoch.AddDays(1) : null,
            });
            var transfer = receiver.Link.Transfers.Single();

            return [.. transfer.Prefix, .. transfer.Payload.Span];
        }
    }

    // A small message in chunks shows more than one of them in a reply, because a reply has at most one that is really large.
    [Test]
    [Arguments(Peek, "")]
    [Arguments(Peek, "omit-message-body")]
    [Arguments(Receive, "43")]
    [Arguments(Receive, "52 01")]
    public async Task A_reply_has_the_same_bytes_as_with_one_block(string operation, string option)
    {
        // Above 255 bytes, because a binary with chunks always has the long form.
        var small = Decode(Join([.. Head, CreateBody(300), Wire.Bytes(StringFooter)])).Message;
        var medium = Decode(Join([.. Head, CreateBody(3000)])).Message;
        var large = Decode(CreateMessage()).Message;
        EncodedMessage[][] cases = [[small], [large], [medium, small, small, medium], [small, medium, small], [small, small]];

        foreach (var messages in cases)
        {
            foreach (var kept in Enumerable.Range(-1, messages.Length + 1))
            {
                var expected = Reply(messages);
                var actual = Reply([.. messages.Select((message, i) => i == kept ? message : ToChunks(message))]);

                await Assert.That(actual.AsSpan().SequenceEqual(expected)).IsTrue();
            }
        }

        byte[] Reply(EncodedMessage[] messages)
        {
            var fixture = new ManagementFixture();
            var token = operation == Receive && option != "43" ? Guid.Parse("00112233-4455-6677-8899-aabbccddeeff") : Guid.Empty;
            fixture.Entity.StoredMessages = [.. messages.Select((message, i) => CreateDelivery(i + 1, message) with { LockToken = token })];
            var numbers = Wire.Write((ref AmqpWriter writer) =>
                writer.WriteInt64Array([.. Enumerable.Range(1, messages.Length).Select(number => (long)number)]));
            var response = operation == Receive
                ? fixture.Send(Receive, ("sequence-numbers", numbers), ("receiver-settle-mode", option))
                : fixture.Send(
                    Peek, ("from-sequence-number", "55 01"), ("message-count", "54 0a"),
                    ("omit-message-body", option.Length == 0 ? "42" : "41"));

            return response.Properties == Ok ? fixture.LastReply : throw new InvalidOperationException(response.Properties);
        }
    }

    /// <summary>
    /// Uses the real broker. What a step allocates includes every array, so less than 85,000 bytes shows that none of them is on
    /// the large object heap.
    /// </summary>
    [Test]
    [NotInParallel]
    public async Task A_message_of_100_MB_is_never_copied()
    {
        var clock = new FakeTimeProvider();
        var broker = new Broker.Broker(
            new BrokerClocks(clock, clock), new MessageRewriter(), new MessagePropertyReaderFactory(), new FakeRuleCompiler());
        broker.Namespace.CreateQueue(new QueueDescription("orders"));
        broker.TryGetEntity("orders", out var queue);
        broker.TryGetEntity("orders/$DeadLetterQueue", out var deadLetters);
        var receiver = new RecordingDeliverySink();

        // The first run fills the pools and creates what the entities need once.
        Run(CreateContent(MessageDecoder.MaxBlockSize));
        var payload = CreateContent(HugeLength);
        var allocated = Run(payload);

        await Assert.That(allocated.Max()).IsLessThan(85_000).Because($"the steps allocated {string.Join(", ", allocated)} bytes");
        await Assert.That(broker.Memory.UsedInBytes).IsEqualTo(0);

        ReadOnlySequence<byte> CreateContent(int length)
        {
            byte[] start = [.. Join(Head), 0x00, 0x53, 0x75, 0xb0, 0, 0, 0, 0];
            System.Buffers.Binary.BinaryPrimitives.WriteInt32BigEndian(start.AsSpan(start.Length - 4), length);

            return ChunkedContent.Create(start, length);
        }

        List<long> Run(ReadOnlySequence<byte> content)
        {
            var steps = new List<long>();
            var item = default(EnqueueItem);
            var delivery = default(OutgoingDelivery);
            Measure(() => item = DecodeChunks(content));
            Measure(() => Require(queue!.Enqueue(item.Message, item.Options).Error));
            Measure(() => Require(queue!.Peek(0, null, new OutgoingDelivery[1]).Error));
            Measure(() =>
            {
                var consumer = queue!.AddConsumer(receiver, new ConsumerOptions(ReceiveMode.PeekLock)).Value!;
                consumer.UpdateCredit(1, drain: false);
                consumer.Close();
                delivery = receiver.Deliveries[^1];
            });
            Measure(() => Require(queue!.Settle(
                delivery.LockToken, new Settlement(SettlementKind.DeadLetter) { DeadLetterReason = "reason" })));

            // Dead-lettering has changed the properties.
            Measure(() =>
            {
                var consumer = deadLetters!.AddConsumer(receiver, new ConsumerOptions(ReceiveMode.ReceiveAndDelete)).Value!;
                consumer.UpdateCredit(1, drain: false);
                consumer.Close();
            });
            var last = receiver.Deliveries[^1].Message;
            if (!ReferenceEquals(last.Chunks, item.Message.Chunks) || ReferenceEquals(last, item.Message))
            {
                throw new InvalidOperationException("The message was not changed, or does not share its chunks.");
            }

            return steps;

            void Measure(Action action)
            {
                var before = GC.GetAllocatedBytesForCurrentThread();
                action();
                steps.Add(GC.GetAllocatedBytesForCurrentThread() - before);
            }
        }

        static void Require(BrokerError error)
        {
            if (!error.IsSuccess)
            {
                throw new InvalidOperationException(error.ToString());
            }
        }
    }

    private static byte[] CreateMessage()
    {
        byte[] body = [0x00, 0x53, 0x75, 0xb0, 0, 0x11, 0, 0, .. ChunkedContent.CreateBytes(0x11_00_00)];

        return Join([.. Head, body, Wire.Bytes(StringFooter)]);
    }

    private static EnqueueItem DecodeChunks(in ReadOnlySequence<byte> payload, bool addMissingId = false) =>
        MessageDecoder.TryDecode(payload, addMissingId, out var item, out var error) ? item : throw new InvalidOperationException(error.Text);

    /// <summary>Puts the body of a message in chunks, whatever its size.</summary>
    private static ChunkedMessage ToChunks(EncodedMessage message)
    {
        var (body, footer) = (message.Sections.Body, message.Sections.Footer);

        return new ChunkedMessage(
            message.Bytes[..body.Offset], message.Sections,
            new MessageChunks(
                ChunkedContent.Split(message.GetSection(body), Math.Max(1, body.Length / 3)), message.Bytes.Slice(footer.Offset, footer.Length)));
    }

    private static OutgoingDelivery CreateDelivery(long number, EncodedMessage message) =>
        TestMessage.CreateDelivery(number, Wire.Bytes(Data)) with { Message = message };

    private static async Task AssertSameAsync(EncodedMessage actual, EncodedMessage expected)
    {
        await Assert.That(actual.Sections).IsEqualTo(expected.Sections);
        await Assert.That(actual.Length).IsEqualTo(expected.Length);
        byte[] bytes = [.. actual.Bytes.Span, .. actual.Chunks?.Content.ToArray() ?? []];
        await Assert.That(bytes.AsSpan().SequenceEqual(expected.Bytes.Span)).IsTrue();
    }
}

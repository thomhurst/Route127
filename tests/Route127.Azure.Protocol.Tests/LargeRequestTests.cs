using System.Buffers;
using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using Route127.Testing;
using Route127.Tests.Shared;
using static Route127.Azure.Protocol.Tests.ManagementFixture;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Messages and requests that the engine passes on in chunks, because they are larger than a block.</summary>
/// <remarks>No client can send one yet, because no entity accepts a message of more than 1 MB.</remarks>
public class LargeRequestTests
{
    private const string Schedule = "com.microsoft:schedule-message";
    private const uint BatchFormat = 0x80013700;
    private const int Megabyte = 1024 * 1024;

    // What the connection has counted. Not exactly what the broker counts.
    private const long Counted = 123_456;

    private readonly ManagementFixture _fixture = new();

    public LargeRequestTests() => _fixture.Entity.SendLimit = 100 * Megabyte;

    [Test]
    [Arguments(1000)]
    [Arguments(64 * 1024)]
    public async Task Scheduled_messages_stay_in_the_chunks_in_which_they_arrived(int chunkSize)
    {
        var large = Join(Properties((0, Text("large"))), CreateBody(3 * Megabyte));
        var small = Join(Properties((0, Text("small"))), Wire.Bytes(Data));
        var request = Request(Schedule, "messages", List(
            Entry(small), Entry(large, ("session-id", Text("s"))), Entry(CreateBody(2 * Megabyte), ("message-id", Text("entry")))));
        var chunks = ChunkedContent.Split(request, chunkSize);

        var response = Send(new ReceivedChunks(chunks, Counted));

        await Assert.That(response.Properties).IsEqualTo(Ok);
        var enqueued = _fixture.Entity.Enqueued;
        await Assert.That(string.Join(' ', enqueued.Select(call => $"{call.Options.MessageId}:{call.Options.SessionId}")))
            .IsEqualTo("small: large:s entry:");
        await Assert.That(Wire.Hex(enqueued[0].Message.Bytes.Span)).IsEqualTo(Wire.Hex(small));
        await Assert.That(enqueued[0].Message.Chunks).IsNull();
        await Assert.That(enqueued[2].Message.Length).IsGreaterThan(2 * Megabyte);
        foreach (var call in enqueued.Skip(1))
        {
            await Assert.That(call.Message.Chunks).IsNotNull();
            await Assert.That(IsPartOf(call.Message.Chunks!.Content, chunks)).IsTrue();
        }

        // The fake entity stores nothing.
        await Assert.That(_fixture.Memory.UsedInBytes).IsEqualTo(0);
    }

    [Test]
    public async Task Request_without_its_messages_has_the_limit_of_any_other()
    {
        var message = CreateBody(2 * Megabyte);
        var padding = Wire.Write((ref AmqpWriter writer) => writer.WriteBinary(new byte[60_000]));
        var entries = Enumerable.Range(0, 36).Select(_ => Entry(Wire.Bytes(Data), ("other", padding))).Append(Entry(message));

        _fixture.Sender.Send(new ReceivedChunks(ChunkedContent.Split(Request(Schedule, "messages", List([.. entries])), 64 * 1024), Counted));

        await AssertRejectedAsync("The request is too large without the messages in it.", "amqp:link:message-size-exceeded");
    }

    [Test]
    public async Task Another_operation_is_refused_when_it_is_larger_than_a_block()
    {
        var request = Request("com.microsoft:set-session-state", "session-state", Encode((ref AmqpWriter writer) =>
            writer.WriteBinary(new byte[(2 * Megabyte) + 1])));

        _fixture.Sender.Send(new ReceivedChunks(ChunkedContent.Split(request, 64 * 1024), Counted));

        await AssertRejectedAsync("The request is too large without the messages in it.", "amqp:link:message-size-exceeded");
    }

    [Test]
    public async Task Messages_have_the_limit_of_the_entity()
    {
        _fixture.Entity.SendLimit = 2 * Megabyte;

        var response = Send(new ReceivedChunks(
            ChunkedContent.Split(Request(Schedule, "messages", List(Entry(CreateBody(2 * Megabyte)))), 64 * 1024), Counted));

        await AssertFailure(response, 403, "amqp:link:message-size-exceeded", $"but can have at most {2 * Megabyte}.");
        await Assert.That(_fixture.Entity.Enqueued).IsEmpty();
        await Assert.That(_fixture.Memory.UsedInBytes).IsEqualTo(0);
    }

    // The same requests in one block and in chunks of any size have the same answer.
    [Test]
    public async Task Truncated_and_random_requests_have_the_same_answer_as_in_one_block()
    {
        var request = Request(Schedule, "messages", List(
            Entry(Join(Properties((0, Text("id"))), Wire.Bytes(Data)), ("message-id", Text("id")), ("session-id", Text("s"))),
            Entry(Wire.Bytes(Data), ("message-id", "53 07")),
            Encode((ref AmqpWriter writer) => WriteMap(ref writer, [("message", "40")], isSymbol: false)), [0x40]));
        var valid = Request(Schedule, "messages", List(Entry(Wire.Bytes(Data), ("message-id", "53 07"))));
        var random = new Random(393);
        var requests = Enumerable.Range(0, request.Length).Select(length => request[..length]).Append(valid).ToList();
        for (var i = 0; i < 3000; i++)
        {
            var changed = (i % 2 == 0 ? request : valid).ToArray();
            for (var changes = random.Next(1, 4); changes > 0; changes--)
            {
                changed[random.Next(changed.Length)] = (byte)random.Next(256);
            }

            requests.Add(changed);
        }

        var different = new List<string>();
        var stored = 0;

        // A fixture keeps every reply, and reading them all for each request would take long.
        foreach (var part in requests.Chunk(50))
        {
            var fixture = new ManagementFixture();
            foreach (var bytes in part)
            {
                var expected = GetAnswer(fixture, sender => sender.Send(bytes));
                var actual = GetAnswer(
                    fixture, sender => sender.Send(new ReceivedChunks(ChunkedContent.Split(bytes, random.Next(1, 40)), 0)));
                if (expected != actual)
                {
                    different.Add($"{Wire.Hex(bytes)}: {expected} / {actual}");
                }
            }

            stored += fixture.Entity.Enqueued.Count;
            await Assert.That(fixture.Memory.UsedInBytes).IsEqualTo(0);
        }

        await Assert.That(different).IsEmpty();
        await Assert.That(stored).IsGreaterThan(20);

        static string GetAnswer(ManagementFixture fixture, Action<TestSender> send)
        {
            var (outcomes, responses, stored) = (fixture.Sender.Outcomes.Length, fixture.Responses.Length, fixture.Entity.Enqueued.Count);
            send(fixture.Sender);

            return string.Join('|', fixture.Sender.Outcomes[outcomes..])
                + string.Join('|', fixture.Responses[responses..].Select(response => response.Properties.Split("statusDescription")[0]))
                + (fixture.Entity.Enqueued.Count - stored);
        }
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task A_batch_cannot_be_larger_than_a_block(bool isSettled)
    {
        var fixture = new EntityLinkFixture();
        fixture.Queue.SendLimit = 100 * Megabyte;
        var sender = fixture.OpenSender();
        var batch = new ReceivedChunks(ChunkedContent.Split(BatchEntry(CreateBody(2 * Megabyte), hasLongSize: true), 64 * 1024), Counted);

        sender.Send(batch, settled: isSettled, format: BatchFormat);

        await Assert.That(sender.Outcomes).IsEquivalentTo(isSettled ? [] : (string[])["Rejected amqp:link:message-size-exceeded"]);
        await Assert.That(fixture.Queue.Enqueued).IsEmpty();
        await Assert.That(batch.IsTakenOver).IsFalse();
    }

    [Test]
    public async Task An_invalid_message_stays_with_the_engine()
    {
        var fixture = new EntityLinkFixture();
        var sender = fixture.OpenSender();
        var message = new ReceivedChunks(ChunkedContent.Split(new byte[2 * Megabyte], 64 * 1024), Counted);

        sender.Send(message);

        await Assert.That(sender.Outcomes.Single()).StartsWith("Rejected");
        await Assert.That(message.IsTakenOver).IsFalse();
    }

    private async Task AssertRejectedAsync(string text, string condition)
    {
        await Assert.That(_fixture.Sender.Outcomes.Single()).IsEqualTo($"Rejected {condition}");
        await Assert.That(_fixture.Sender.Link.Settlements.Single().Outcome.Error?.Description).Contains(text);
        await Assert.That(_fixture.Responses).IsEmpty();
        await Assert.That(_fixture.Entity.Enqueued).IsEmpty();
        await Assert.That(_fixture.Memory.UsedInBytes).IsEqualTo(0);
    }

    /// <summary>Sends a request as the engine does: it has counted the chunks, and gives back what nobody takes over.</summary>
    private TestResponse Send(ReceivedChunks request)
    {
        _fixture.Memory.Add(Counted);
        _fixture.Sender.Send(request);
        if (!request.IsTakenOver)
        {
            _fixture.Memory.Release(Counted);
        }

        return _fixture.Responses.Single();
    }

    private static byte[] Request(string operation, string key, byte[] value) => Join(
        Properties((0, "53 01")), ApplicationProperties(("operation", Text(operation))),
        Encode((ref AmqpWriter writer) =>
        {
            writer.WriteDescriptor(AmqpDescriptor.AmqpValue);
            var map = writer.BeginMap();
            writer.WriteString(key);
            writer.WriteEncoded(value);
            writer.EndMap(map, 1);
        }));

    private static byte[] Entry(byte[] message, params (string Key, string Value)[] keys) => Encode((ref AmqpWriter writer) =>
    {
        var map = writer.BeginMap();
        writer.WriteString("message");
        writer.WriteBinary(message);
        foreach (var (key, value) in keys)
        {
            writer.WriteString(key);
            writer.WriteEncoded(Wire.Bytes(value));
        }

        writer.EndMap(map, keys.Length + 1);
    });

    private static byte[] List(params byte[][] elements) => Encode((ref AmqpWriter writer) =>
    {
        var list = writer.BeginList();
        foreach (var element in elements)
        {
            writer.WriteEncoded(element);
        }

        writer.EndList(list, elements.Length);
    });

    /// <summary>Does the same as <see cref="Wire.Write"/> for values of any size.</summary>
    private static byte[] Encode(Wire.WriteAction write)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        write(ref writer);
        writer.Flush();
        writer.Dispose();

        return output.WrittenSpan.ToArray();
    }

    private static bool IsPartOf(in ReadOnlySequence<byte> part, in ReadOnlySequence<byte> whole)
    {
        var arrays = new HashSet<byte[]>();
        foreach (var memory in whole)
        {
            arrays.Add(GetArray(memory));
        }

        foreach (var memory in part)
        {
            if (!arrays.Contains(GetArray(memory)))
            {
                return false;
            }
        }

        return true;

        static byte[] GetArray(ReadOnlyMemory<byte> memory) =>
            System.Runtime.InteropServices.MemoryMarshal.TryGetArray(memory, out var array) ? array.Array! : [];
    }
}

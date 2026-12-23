using System.Buffers;
using System.Net;
using Route127.Amqp;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.ProtocolTests.Smoke;
using Route127.Amqp.Server.Tests;
using Route127.Azure.Broker;
using Route127.Tests.Shared;

namespace Route127.Azure.Tests;

/// <summary>
/// Messages of up to 100 MB, from raw frames on a real connection to the real broker. No entity that a client can create accepts one
/// yet, so the tests raise the limit of the queue directly.
/// </summary>
/// <remarks>Whether a message has arrived is known from the answers of the server, so no test depends on time.</remarks>
[NotInParallel]
public class LargeMessageTests
{
    private const int Megabyte = 1024 * 1024;
    private const int Huge = 100_000_000;
    private const int PartLength = 60_000;
    private const string ServerBusy = "com.microsoft:server-busy";
    private const string TooLarge = "amqp:link:message-size-exceeded";

    private const string ConfigJson = """
        {
          "UserConfig": {
            "Namespaces": [{ "Name": "sbemulatorns", "Queues": [{ "Name": "large", "Properties": {} }, { "Name": "small", "Properties": {} }] }]
          }
        }
        """;

    [Test]
    public async Task A_message_of_100_MB_arrives_while_other_links_send_small_ones(CancellationToken cancellationToken)
    {
        await using var server = await StartAsync(budget: 200 * Megabyte, cancellationToken);
        using var transport = await ConnectAsync(server, cancellationToken);
        var client = transport.CreateClient();
        await client.BeginAsync();
        await client.SendAsync(Frames.Begin(channel: 1));
        await client.ExpectAsync<Begin>();
        await client.AttachSenderAsync(0, Frames.AttachSender(0, address: "large"));
        await client.AttachSenderAsync(1, Frames.AttachSender(1, address: "small"));
        await client.AttachSenderAsync(0, Frames.AttachSender(0, "other", channel: 1, address: "small"));
        var content = ChunkedContent.Create(GetDataHeader(Huge), Huge);

        await client.SendAsync(Frames.Transfer(0, 0, "large", [], more: true));
        var small = 0u;
        var part = 0;
        for (var rest = content; rest.Length > 0; rest = rest.Slice(Math.Min(PartLength, rest.Length)), part++)
        {
            await client.SendAsync(Frames.Transfer(0, null, null, rest.Slice(0, Math.Min(PartLength, rest.Length)).ToArray(), more: true));
            if (part % 100 == 0)
            {
                // Both are accepted although the large message is not complete.
                await client.SendAsync(
                    Frames.Transfer(1, ++small, $"s{small}", Frames.Message("small")),
                    Frames.Transfer(0, small, $"s{small}", Frames.Message("small"), channel: 1));
                await ExpectAcceptedAsync(client, small);
                await ExpectAcceptedAsync(client, small);
            }
        }

        await Assert.That(GetEntity(server, "large").Peek(0, null, new OutgoingDelivery[1]).Value).IsEqualTo(0);
        await client.SendAsync(Frames.Transfer(0, null, null, []));
        await ExpectAcceptedAsync(client, 0);

        var peeked = new OutgoingDelivery[1];
        GetEntity(server, "large").Peek(0, null, peeked);
        var chunks = peeked[0].Message.Chunks!.Content;
        await Assert.That(AreEqual(chunks, content)).IsTrue();
        await Assert.That(GetMemory(server).UsedInBytes).IsBetween(Huge, Huge + (2 * Megabyte));
        await Assert.That(GetMemory(server).RefusalCount).IsEqualTo(0);
        await client.CloseAsync();
    }

    [Test]
    public async Task One_of_two_messages_that_do_not_fit_together_is_accepted_and_the_other_can_be_sent_again(CancellationToken cancellationToken)
    {
        await using var server = await StartAsync(budget: 16 * Megabyte, cancellationToken);
        using var firstTransport = await ConnectAsync(server, cancellationToken);
        using var secondTransport = await ConnectAsync(server, cancellationToken);
        var first = await OpenAsync(firstTransport);
        var second = await OpenAsync(secondTransport);

        // Each could still be completed alone, but not both.
        await SendPartsAsync(first, 0, GetMessage(10 * Megabyte), end: 6 * Megabyte);
        await first.ExpectNothingElseAsync();
        await SendPartsAsync(second, 0, GetMessage(10 * Megabyte), end: 6 * Megabyte);
        await second.ExpectNothingElseAsync();
        await SendPartsAsync(first, 0, GetMessage(10 * Megabyte), start: 6 * Megabyte);
        await ExpectAcceptedAsync(first, 0);
        await SendPartsAsync(second, 0, GetMessage(10 * Megabyte), start: 6 * Megabyte);
        await ExpectRefusedAsync(second, 0, ServerBusy);
        await Assert.That(CountMessages(server)).IsEqualTo(1);

        await ReceiveAllAsync(server);
        await Assert.That(GetMemory(server).UsedInBytes).IsEqualTo(0);
        await SendPartsAsync(second, 1, GetMessage(10 * Megabyte));
        await ExpectAcceptedAsync(second, 1);
        await Assert.That(CountMessages(server)).IsEqualTo(1);
    }

    [Test]
    public async Task A_message_that_can_never_fit_has_its_own_error_and_the_link_accepts_the_next(CancellationToken cancellationToken)
    {
        await using var server = await StartAsync(budget: 8 * Megabyte, cancellationToken);
        using var transport = await ConnectAsync(server, cancellationToken);
        var client = await OpenAsync(transport);

        await SendPartsAsync(client, 0, GetMessage(8 * Megabyte));
        var error = await ExpectRefusedAsync(client, 0, TooLarge);
        await Assert.That(error).Contains($"the whole memory budget of {8 * Megabyte} bytes").And.Contains("ROUTE127_MEMORY_BUDGET_MB");
        await Assert.That((GetMemory(server).RefusalCount, GetMemory(server).UsedInBytes)).IsEqualTo((0L, 0L));

        await SendPartsAsync(client, 1, GetMessage(6 * Megabyte));
        await ExpectAcceptedAsync(client, 1);
    }

    [Test]
    [Arguments("aborted")]
    [Arguments("detached")]
    [Arguments("disconnected")]
    public async Task A_message_that_is_not_completed_gives_everything_back(string end, CancellationToken cancellationToken)
    {
        await using var server = await StartAsync(budget: 64 * Megabyte, cancellationToken);
        var memory = GetMemory(server);
        using (var transport = await ConnectAsync(server, cancellationToken))
        {
            var client = await OpenAsync(transport);
            await SendPartsAsync(client, 0, GetMessage(20 * Megabyte), end: 10 * Megabyte);
            await client.ExpectNothingElseAsync();
            await Assert.That(memory.UsedInBytes).IsGreaterThan(10 * Megabyte);
            if (end == "aborted")
            {
                await client.SendAsync(Frames.Transfer(0, null, null, [], aborted: true));
                await client.ExpectNothingElseAsync();
                await Assert.That(memory.UsedInBytes).IsEqualTo(0);
            }
            else if (end == "detached")
            {
                await client.SendAsync(Frames.Detach(0));
                await client.ExpectAsync<Detach>();
            }
        }

        await Eventually.IsTrueAsync(() => memory.UsedInBytes == 0);
    }

    [Test]
    public async Task Others_can_send_while_many_clients_do_not_complete_a_large_message(CancellationToken cancellationToken)
    {
        const int Budget = 64 * Megabyte;
        await using var server = await StartAsync(Budget, cancellationToken);
        var transports = new List<TcpTransport>();
        try
        {
            // The first two could fill the budget, and the others go to their own limits.
            for (var i = 0; i < 12; i++)
            {
                transports.Add(await ConnectAsync(server, cancellationToken));
                var client = await OpenAsync(transports[^1]);
                await SendPartsAsync(client, 0, GetMessage(40 * Megabyte), end: (i == 0 ? 24 : 5) * Megabyte);
                await client.ExpectNothingElseAsync();
            }

            var memory = GetMemory(server);
            await Assert.That(memory.UsedInBytes).IsBetween(24 * Megabyte, (24 + 16 + 1) * Megabyte);

            using var other = await ConnectAsync(server, cancellationToken);
            var sender = await OpenAsync(other, "small");
            for (var id = 0u; id < 40; id++)
            {
                await SendPartsAsync(sender, id, GetMessage(200_000));
                await ExpectAcceptedAsync(sender, id);
            }

            await Assert.That(memory.RefusalCount).IsEqualTo(0);
        }
        finally
        {
            transports.ForEach(transport => transport.Dispose());
        }
    }

    [Test]
    public async Task A_large_message_can_be_scheduled(CancellationToken cancellationToken)
    {
        const int Length = 20 * Megabyte;
        await using var server = await StartAsync(budget: 64 * Megabyte, cancellationToken);
        using var transport = await ConnectAsync(server, cancellationToken);
        var client = transport.CreateClient();
        await client.BeginAsync();
        await client.AttachSenderAsync(0, Frames.AttachSender(0, address: "large/$management"));
        await client.AttachReceiverAsync(
            1, Frames.AttachReceiver(1, target: Frames.Target("reply"), address: "large/$management"));
        await client.SendAsync(Frames.LinkFlow(1, credit: 10));
        var message = GetMessage(Length);

        await SendPartsAsync(client, 0, CreateScheduleRequest(message));
        await client.SkipToAsync<Transfer>();

        var peeked = new OutgoingDelivery[1];
        await Assert.That(GetEntity(server, "large").Peek(0, null, peeked).Value).IsEqualTo(1);
        await Assert.That(peeked[0].State).IsEqualTo(MessageState.Scheduled);
        await Assert.That(AreEqual(peeked[0].Message.Chunks!.Content, new ReadOnlySequence<byte>(message))).IsTrue();
        await Assert.That(GetMemory(server).UsedInBytes).IsBetween(Length, Length + Megabyte);
        await Assert.That(GetEntity(server, "large").CancelScheduled([peeked[0].SequenceNumber]).IsSuccess).IsTrue();
        await Assert.That(GetMemory(server).UsedInBytes).IsEqualTo(0);
    }

    /// <summary>Starts a server whose queue <c>large</c> accepts messages of 100 MB.</summary>
    private static async Task<EmulatorServer> StartAsync(long budget, CancellationToken cancellationToken)
    {
        var server = await EmulatorServer.StartAsync(
            new EmulatorServerOptions { ConfigJson = ConfigJson, MemoryBudgetInBytes = budget }, cancellationToken);
        var queue = (MessageEntity)GetEntity(server, "large");
        queue.Update(
            new EntitySettings((QueueDescription)queue.Description with { MaxMessageSizeInKilobytes = 100 * 1024, MaxSizeInMegabytes = 5120 }),
            EntityTimes.GetTicks(TimeProvider.System));

        return server;
    }

    private static Task<TcpTransport> ConnectAsync(EmulatorServer server, CancellationToken cancellationToken) =>
        TcpTransport.ConnectAsync(new IPEndPoint(IPAddress.Loopback, server.AmqpPort), cancellationToken);

    /// <summary>Opens a connection with a link to a queue, whose handle is 0.</summary>
    private static async Task<ProtocolClient> OpenAsync(TcpTransport transport, string queue = "large")
    {
        var client = transport.CreateClient();
        await client.BeginAsync();
        await client.AttachSenderAsync(0, Frames.AttachSender(0, address: queue));

        return client;
    }

    /// <summary>Sends a part of a message on the link 0. The first part starts the message, and the last one completes it.</summary>
    private static async Task SendPartsAsync(ProtocolClient client, uint id, byte[] message, int start = 0, int? end = null)
    {
        for (var position = start; position < (end ?? message.Length); position += PartLength)
        {
            var part = message.AsSpan(position, Math.Min(PartLength, (end ?? message.Length) - position));
            await client.SendAsync(Frames.Transfer(
                0, position == 0 ? id : null, position == 0 ? $"t{id}" : null, part, more: position + part.Length < message.Length));
        }
    }

    private static async Task ExpectAcceptedAsync(ProtocolClient client, uint id)
    {
        var answer = await client.SkipToAsync<Disposition>();
        await Assert.That((answer.First, answer.State, answer.Error?.ToString())).IsEqualTo((id, AmqpDescriptor.Accepted, null));
    }

    /// <summary>Expects an error, and returns its text.</summary>
    private static async Task<string?> ExpectRefusedAsync(ProtocolClient client, uint id, string condition)
    {
        var answer = await client.SkipToAsync<Disposition>();
        await Assert.That((answer.First, answer.Error?.Condition)).IsEqualTo((id, condition));

        return answer.Error?.Description;
    }

    private static IMessageEntity GetEntity(EmulatorServer server, string path) =>
        server.Broker.TryGetEntity(path, out var entity) ? entity : throw new InvalidOperationException($"There is no {path}.");

    private static MemoryBudget GetMemory(EmulatorServer server) => ((Broker.Broker)server.Broker).Memory;

    private static int CountMessages(EmulatorServer server) => GetEntity(server, "large").Peek(0, null, new OutgoingDelivery[10]).Value;

    private static async Task ReceiveAllAsync(EmulatorServer server)
    {
        var result = GetEntity(server, "large").DeleteMessages(10, DateTimeOffset.MaxValue, null);
        await Assert.That((result.IsSuccess, result.Value)).IsEqualTo((true, 1));
    }

    private static byte[] GetMessage(int length) => [.. GetDataHeader(length), .. ChunkedContent.CreateBytes(length)];

    /// <summary>The start of a data section, in front of its bytes.</summary>
    private static byte[] GetDataHeader(int length) =>
        [0x00, 0x53, 0x75, 0xb0, (byte)(length >> 24), (byte)(length >> 16), (byte)(length >> 8), (byte)length];

    private static byte[] CreateScheduleRequest(byte[] message)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        new AmqpMessageProperties { ReplyTo = "reply"u8 }.WriteTo(ref writer);
        writer.WriteDescriptor(AmqpDescriptor.ApplicationProperties);
        var properties = writer.BeginMap();
        writer.WriteString("operation");
        writer.WriteString("com.microsoft:schedule-message");
        writer.EndMap(properties, 1);
        writer.WriteDescriptor(AmqpDescriptor.AmqpValue);
        var body = writer.BeginMap();
        writer.WriteString("messages");
        var messages = writer.BeginList();
        var entry = writer.BeginMap();
        writer.WriteString("message");
        writer.WriteBinary([.. CreateAnnotations(), .. message]);
        writer.EndMap(entry, 1);
        writer.EndList(messages, 1);
        writer.EndMap(body, 1);
        writer.Flush();
        writer.Dispose();

        return output.WrittenSpan.ToArray();
    }

    private static byte[] CreateAnnotations()
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new AmqpWriter(output);
        writer.WriteDescriptor(AmqpDescriptor.MessageAnnotations);
        var map = writer.BeginMap();
        writer.WriteSymbol("x-opt-scheduled-enqueue-time");
        writer.WriteTimestamp(DateTimeOffset.UtcNow.AddDays(1).ToUnixTimeMilliseconds());
        writer.EndMap(map, 1);
        writer.Flush();
        writer.Dispose();

        return output.WrittenSpan.ToArray();
    }

    /// <summary>Compares two contents that are in different chunks, without one block for either.</summary>
    private static bool AreEqual(ReadOnlySequence<byte> actual, ReadOnlySequence<byte> expected)
    {
        if (actual.Length != expected.Length)
        {
            return false;
        }

        while (!actual.IsEmpty)
        {
            var length = Math.Min(actual.FirstSpan.Length, expected.FirstSpan.Length);
            if (!actual.FirstSpan[..length].SequenceEqual(expected.FirstSpan[..length]))
            {
                return false;
            }

            actual = actual.Slice(length);
            expected = expected.Slice(length);
        }

        return true;
    }
}

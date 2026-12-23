using System.Buffers;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Amqp.Server.Links;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>Messages that are too large for one block. The engine collects them in chunks and passes these on.</summary>
public class LargeMessageTests
{
    private const int Megabyte = 1024 * 1024;
    private const int MaxBlockSize = LinkAttachResult.DefaultMaxBlockSize;
    private const int FrameLength = 200_000;

    // An array of this size is on the large object heap.
    private const int LargeArray = 85_000;

    // A transactional state with an id of 32 bytes, the most that AMQP 1.0 allows (part 4, section 4.5.4).
    private static readonly byte[] LongestTransactionId = [0x00, 0x53, 0x34, 0xc0, 0x23, 0x01, 0xa0, 0x20, .. new byte[32]];

    [Test]
    [Arguments(MaxBlockSize, false)]
    [Arguments(MaxBlockSize + 1, true)]
    [Arguments(3 * Megabyte + 7, true)]
    public async Task A_message_above_the_size_of_a_block_arrives_in_chunks(int length, bool isInChunks)
    {
        var (server, endpoint) = await StartAsync();
        var used = -1L;
        endpoint.Received = _ => used = server.Memory.Used;
        var content = ChunkedContent.CreateBytes(length);

        await SendAsync(server, 0, 0, content, isComplete: true);
        await server.Received.ReadAsync(AmqpDescriptor.Disposition);

        var chunks = endpoint.Chunks.Single();
        await Assert.That(endpoint.Contents.Single().AsSpan().SequenceEqual(content)).IsTrue();
        await Assert.That(chunks is not null).IsEqualTo(isInChunks);

        // The endpoint reserves room for a message in one block. That of a large one is counted without a gap.
        await Assert.That(used).IsEqualTo(isInChunks ? GetCharge(length) : 0);
        await Assert.That(server.Memory.Used).IsEqualTo(0);
        foreach (var chunk in chunks is null ? [] : ToArray(chunks.Content))
        {
            await Assert.That(chunk.Length).IsLessThan(LargeArray);
        }
    }

    [Test]
    public async Task The_endpoint_can_take_over_what_is_counted()
    {
        var (server, endpoint) = await StartAsync();
        var counted = 0L;
        endpoint.Received = chunks => counted = chunks!.TakeOver();

        await SendAsync(server, 0, 0, new byte[2 * Megabyte], isComplete: true);
        await server.Received.ReadAsync(AmqpDescriptor.Disposition);

        await Assert.That(counted).IsEqualTo(GetCharge(2 * Megabyte));
        await Assert.That(server.Memory.Used).IsEqualTo(counted);
        await Assert.That(() => endpoint.Chunks.Single()!.TakeOver()).Throws<InvalidOperationException>();
    }

    [Test]
    public async Task Is_counted_as_it_arrives_and_not_for_its_connection()
    {
        var (server, _) = await StartAsync();
        await SendAsync(server, 0, 0, new byte[9 * Megabyte], isComplete: false);
        await server.ExpectNothingElseAsync();
        await Assert.That(server.Memory.Used).IsEqualTo(GetCharge(9 * Megabyte));

        // The connection still has all of its own limit, which is lower than that.
        var links = (uint)(ConnectionMemory.HighestMaxPartialBytes / GetCharge(FrameLength));
        for (var handle = 1u; handle <= links; handle++)
        {
            await OpenAsync(server, handle);
            await SendAsync(server, handle, handle, new byte[FrameLength], isComplete: false);
        }

        for (var handle = 1u; handle <= links; handle++)
        {
            await SendNextAsync(server, handle, [], isComplete: true);
            await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        }

        await Assert.That(server.Memory.Refusals).IsEmpty();
    }

    [Test]
    [Arguments("aborted")]
    [Arguments("too large")]
    [Arguments("invalid")]
    [Arguments("detach")]
    [Arguments("detach by server")]
    [Arguments("end")]
    [Arguments("close")]
    [Arguments("disconnect")]
    [Arguments("shutdown")]
    [Arguments("failure")]
    public async Task Gives_everything_back_when_the_message_ends_in_another_way(string end)
    {
        var (server, endpoint) = await StartAsync(maxMessageSize: 4 * Megabyte);
        await SendAsync(server, 0, 0, new byte[3 * Megabyte], isComplete: false);
        await server.ExpectNothingElseAsync();
        await Assert.That(server.Memory.Used).IsGreaterThan(3 * Megabyte);

        switch (end)
        {
            case "aborted":
                await server.SendAsync(Frames.Transfer(0, null, null, [], aborted: true));
                break;
            case "too large":
                await SendNextAsync(server, 0, new byte[Megabyte + 1], isComplete: false);
                break;
            case "invalid":
                await server.SendAsync(Frames.Transfer(0, 1, "t", [1], more: true));
                break;
            case "detach":
                await server.SendAsync(Frames.Detach(0));
                break;
            case "detach by server":
                endpoint.Link.Detach(error: null);
                break;
            case "end":
                await server.SendAsync(Frames.End());
                break;
            case "close":
                await server.SendAsync(Frames.Close());
                break;
            case "disconnect":
                server.Connection.Disconnect();
                break;
            case "shutdown":
                await server.Connection.ShutDownAsync();
                break;
            case "failure":
                endpoint.Received = _ => throw new InvalidOperationException("Test");
                await SendNextAsync(server, 0, new byte[1], isComplete: true);
                break;
        }

        await Eventually.IsTrueAsync(() => server.Memory.Used == 0);
        await Assert.That(server.Memory.Refusals).IsEmpty();
    }

    [Test]
    public async Task One_of_two_messages_that_do_not_fit_together_is_dropped_at_once_and_can_be_sent_again()
    {
        var (server, first) = await StartAsync(budget: 10 * Megabyte);
        await OpenAsync(server, 1);

        // Each has less than half of the budget now, and needs more than half in the end.
        await SendAsync(server, 0, 0, new byte[4 * Megabyte], isComplete: false);
        await SendAsync(server, 1, 1, new byte[3 * Megabyte], isComplete: false);
        await server.ExpectNothingElseAsync();
        await Assert.That(server.Memory.Used).IsEqualTo(GetCharge(4 * Megabyte));

        await SendNextAsync(server, 0, new byte[2 * Megabyte], isComplete: true);
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition().First).IsEqualTo(0u);
        await Assert.That(first.Contents.Single().Length).IsEqualTo(6 * Megabyte);

        await SendNextAsync(server, 1, new byte[3 * Megabyte], isComplete: true);
        await ExpectRefusalAsync(server, 1, MemoryLimit.Connection);

        await SendAsync(server, 1, 2, new byte[6 * Megabyte], isComplete: true);
        var answer = await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await Assert.That(answer.Disposition().First).IsEqualTo(2u);
        await Assert.That(server.Memory.Refusals.Count).IsEqualTo(1);
        await Assert.That(server.Memory.Used).IsEqualTo(0);
    }

    [Test]
    public async Task What_others_store_is_a_reason_to_try_again()
    {
        var (server, _) = await StartAsync(budget: 10 * Megabyte);
        server.Memory.Add(8 * Megabyte);

        await SendAsync(server, 0, 0, new byte[4 * Megabyte], isComplete: true);

        await ExpectRefusalAsync(server, 0, MemoryLimit.Budget);
        await Assert.That(server.Memory.Used).IsEqualTo(8 * Megabyte);
    }

    // Trying again is of no use. The length is known only after the last frame, although the message is dropped long before.
    [Test]
    public async Task A_message_that_is_larger_than_the_budget_has_an_error_of_its_own()
    {
        var observer = new CountingObserver();
        var (server, endpoint) = await StartAsync(budget: 4 * Megabyte, observer: observer);

        // The content alone would fit, but not with what is counted besides it.
        await SendAsync(server, 0, 0, new byte[4 * Megabyte], isComplete: false);
        await server.ExpectNothingElseAsync();
        await Assert.That((server.Memory.Used, server.Memory.Refusals.Count)).IsEqualTo((0L, 0));

        await SendNextAsync(server, 0, [], isComplete: true);
        await ExpectRefusalAsync(server, 0, MemoryLimit.WholeBudget);
        await Assert.That(observer.Reasons.Single()).IsEqualTo(MessageRefusal.TooLarge);

        await SendAsync(server, 0, 1, new byte[3 * Megabyte], isComplete: true);
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition().First).IsEqualTo(1u);
        await Assert.That(endpoint.Contents.Single().Length).IsEqualTo(3 * Megabyte);
    }

    [Test]
    public async Task A_dropped_message_that_grows_above_the_limit_of_the_link_is_too_large_for_it()
    {
        var (server, _) = await StartAsync(maxMessageSize: 5 * Megabyte, budget: 4 * Megabyte);

        await SendAsync(server, 0, 0, new byte[6 * Megabyte], isComplete: true);

        var frame = await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await Assert.That(GetError(frame).Condition).IsEqualTo(AmqpErrorConditions.MessageSizeExceeded);
        await Assert.That(server.Memory.Refusals).IsEmpty();
    }

    // Requests free memory, but a large one can only send messages.
    [Test]
    public async Task A_link_that_ignores_the_budget_needs_room_for_a_large_message_only()
    {
        var (server, endpoint) = await StartAsync(budget: 0, maxBlockSize: 2 * Megabyte, ignoresBudget: true);

        await SendAsync(server, 0, 0, new byte[2 * Megabyte - FrameLength], isComplete: true);
        await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await Assert.That(endpoint.Contents.Single().Length).IsEqualTo(2 * Megabyte - FrameLength);
        await Assert.That(endpoint.Chunks.Single()).IsNull();

        await SendAsync(server, 0, 1, new byte[2 * Megabyte + 1], isComplete: true);
        await ExpectRefusalAsync(server, 1, MemoryLimit.WholeBudget);
        await Assert.That(server.Memory.Used).IsEqualTo(0);
    }

    // The limit of the connection has its lowest value in this budget. A message has to fit there until it is larger than a block.
    [Test]
    [Arguments(2 * Megabyte, false)]
    [Arguments(2 * Megabyte + 1, true)]
    [Arguments(5 * Megabyte, true)]
    public async Task A_message_reaches_the_size_of_the_largest_block_in_a_small_budget(int length, bool isInChunks)
    {
        var (server, endpoint) = await StartAsync(budget: 16 * Megabyte, maxBlockSize: LinkAttachResult.LargestMaxBlockSize);

        // With these frames, the message has exactly the size of a block before it becomes larger.
        await server.SendAsync(Frames.Transfer(0, 0, "t", [], more: true, state: LongestTransactionId));
        foreach (var part in new byte[length].Chunk(ChunkBuffer.ChunkSize))
        {
            await server.SendAsync(Frames.Transfer(0, null, null, part, more: true));
        }

        await SendNextAsync(server, 0, [], isComplete: true);
        await server.Received.ReadAsync(AmqpDescriptor.Disposition);

        await Assert.That(server.Memory.Refusals).IsEmpty();
        await Assert.That(endpoint.Lengths.Single()).IsEqualTo(length);
        await Assert.That(endpoint.Chunks.Single() is not null).IsEqualTo(isInChunks);
        await Assert.That(server.Memory.Used).IsEqualTo(0);
    }

    // A message in one frame always arrives in one block, so a block cannot be smaller than a frame.
    [Test]
    [Arguments(0, false)]
    [Arguments(32_768, false)]
    [Arguments(LinkAttachResult.SmallestMaxBlockSize - 1, false)]
    [Arguments(LinkAttachResult.SmallestMaxBlockSize, true)]
    [Arguments(LinkAttachResult.LargestMaxBlockSize, true)]
    [Arguments(LinkAttachResult.LargestMaxBlockSize + 1, false)]
    public async Task The_size_of_a_block_has_limits(int maxBlockSize, bool isValid)
    {
        var server = await new LinkServer
        {
            Answer = (context, _) => new(Accept(context, new Endpoint(), 100 * Megabyte, maxBlockSize, ignoresBudget: false, observer: null)),
        }.BeginAsync();

        await server.SendAsync(Frames.Attach(0));
        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        if (!isValid)
        {
            await server.Received.ReadAsync(AmqpDescriptor.Detach);
        }

        await server.ExpectNothingElseAsync();
    }

    // What the thread allocates besides the chunks is less than the smallest array of the large object heap, so there is no such array.
    [Test]
    public async Task A_message_of_100_MB_costs_its_size_and_needs_no_large_array()
    {
        const int Length = 100_000_000;
        var endpoint = new Endpoint { KeepsContents = false };
        var host = new AmqpConnectionHost(
            new AmqpServerIdentity("Test", "1"), new FakeMemoryBudget(), TimeProvider.System, NullLogger.Instance,
            session => new LinkRegistry(session, new FakeResolver(context => Accept(context, endpoint, 104_857_600, MaxBlockSize, false, null))));
        var connection = new AmqpConnection(host, new DuplexPipePair().Server, new ConnectionInfo("c1", null, false, false));
        var session = new AmqpSession(connection, 0, new AmqpBegin { IncomingWindow = int.MaxValue });
        session.OnAttach(Frames.Attach(0).AsSpan(8));
        var frame = Frames.Transfer(0, null, null, new byte[FrameLength], more: true);

        // The first message creates what the connection needs once.
        Send(0, 2 * Megabyte);
        var allocated = Send(1, Length);

        await Assert.That(endpoint.Lengths.Count).IsEqualTo(2);
        await Assert.That(endpoint.Lengths[1]).IsEqualTo(Length);
        await Assert.That(allocated).IsLessThan(GetCharge(Length) + LargeArray);

        // The limits count nearly what the message really needs.
        await Assert.That(GetCharge(Length)).IsLessThan(Length + (Length / 100));

        long Send(uint id, int length)
        {
            var first = Frames.Transfer(0, id, "t", [], more: true);
            var last = Frames.Transfer(0, null, null, [], more: false);
            var before = GC.GetAllocatedBytesForCurrentThread();
            session.OnTransfer(first.AsSpan(8));
            for (var i = 0; i < length / FrameLength; i++)
            {
                session.OnTransfer(frame.AsSpan(8));
            }

            session.OnTransfer(last.AsSpan(8));
            return GC.GetAllocatedBytesForCurrentThread() - before;
        }
    }

    private static long GetCharge(long length) => IncomingLink.PartialOverhead + ChunkBuffer.GetCharge(length);

    private static List<byte[]> ToArray(in ReadOnlySequence<byte> content)
    {
        var arrays = new List<byte[]>();
        foreach (var memory in content)
        {
            System.Runtime.InteropServices.MemoryMarshal.TryGetArray(memory, out var array);
            arrays.Add(array.Array!);
        }

        return arrays;
    }

    /// <summary>Opens a connection on which every link accepts large messages, and a link with handle 0.</summary>
    private static async Task<(LinkServer Server, Endpoint Endpoint)> StartAsync(
        int maxMessageSize = 100 * Megabyte, long budget = long.MaxValue, int maxBlockSize = MaxBlockSize, bool ignoresBudget = false,
        ILinkObserver? observer = null)
    {
        var endpoints = new List<Endpoint>();
        var server = await new LinkServer
        {
            Memory = new FakeMemoryBudget { Limit = budget },
            Answer = (context, _) =>
            {
                context.Link.GrantCredit(100);
                endpoints.Add(new Endpoint());

                return new(Accept(context, endpoints[^1], maxMessageSize, maxBlockSize, ignoresBudget, observer));
            },
        }.BeginAsync();
        await OpenAsync(server, 0);

        return (server, endpoints[0]);
    }

    private static async Task OpenAsync(LinkServer server, uint handle)
    {
        await server.SendAsync(Frames.Attach(handle, name: $"sender-{handle}"));
        await server.Received.ReadAsync(AmqpDescriptor.Attach);
        await server.Received.ReadAsync(AmqpDescriptor.Flow);
    }

    private static LinkAttachResult Accept(
        AttachContext context, Endpoint endpoint, int maxMessageSize, int maxBlockSize, bool ignoresBudget, ILinkObserver? observer)
    {
        endpoint.Link = context.Link;

        return new LinkAttachResult
        {
            Incoming = endpoint, MaxMessageSize = (ulong)maxMessageSize, MaxBlockSize = maxBlockSize, IgnoresMemoryBudget = ignoresBudget,
            Observer = observer,
        };
    }

    private static async Task SendAsync(LinkServer server, uint handle, uint id, byte[] content, bool isComplete)
    {
        await server.SendAsync(Frames.Transfer(handle, id, "t", [], more: true));
        await SendNextAsync(server, handle, content, isComplete);
    }

    private static async Task SendNextAsync(LinkServer server, uint handle, byte[] content, bool isComplete)
    {
        foreach (var part in content.Chunk(FrameLength))
        {
            await server.SendAsync(Frames.Transfer(handle, null, null, part, more: true));
        }

        if (isComplete)
        {
            await server.SendAsync(Frames.Transfer(handle, null, null, [], more: false));
        }
    }

    private static async Task ExpectRefusalAsync(LinkServer server, uint id, MemoryLimit limit)
    {
        var frame = await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await Assert.That((frame.Disposition().First, GetError(frame))).IsEqualTo((id, ("test:busy", limit.ToString())));
    }

    private static (string Condition, string Description) GetError(ReceivedFrame frame)
    {
        var error = AmqpError.Decode(AmqpRejected.Decode(AmqpDisposition.Decode(frame.Body).State).Error);

        return (Encoding.ASCII.GetString(error.Condition), Encoding.UTF8.GetString(error.Description.Value));
    }

    private sealed class CountingObserver : ILinkObserver
    {
        public bool CountsDeliveries => false;

        public List<MessageRefusal> Reasons { get; } = [];

        public void OnDelivered(int count)
        {
        }

        public void OnRefused(MessageRefusal reason) => Reasons.Add(reason);
    }

    private sealed class FakeResolver(Func<AttachContext, LinkAttachResult> attach) : ILinkEndpointResolver
    {
        public ValueTask<LinkAttachResult> AttachAsync(AttachContext context, CancellationToken ct) => new(attach(context));
    }

    /// <summary>Accepts each message. Written by the read loop, and read by a test that has seen the answer.</summary>
    private sealed class Endpoint : IIncomingLink
    {
        public IAmqpLink Link { get; set; } = null!;

        public bool KeepsContents { get; init; } = true;

        /// <summary>Runs during each message, before the answer.</summary>
        public Action<ReceivedChunks?>? Received { get; set; }

        public List<ReceivedChunks?> Chunks { get; } = [];

        public List<byte[]> Contents { get; } = [];

        public List<long> Lengths { get; } = [];

        public void OnMessage(in IncomingDelivery delivery)
        {
            Lengths.Add(delivery.Length);
            if (KeepsContents)
            {
                Chunks.Add(delivery.Chunks);
                Contents.Add(delivery.Chunks?.Content.ToArray() ?? delivery.Payload.ToArray());
            }

            Received?.Invoke(delivery.Chunks);
            Link.Settle(delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        }

        public void OnDetached()
        {
        }
    }
}

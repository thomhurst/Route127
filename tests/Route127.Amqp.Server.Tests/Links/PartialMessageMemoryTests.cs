using System.Text;
using Route127.Amqp.Server.Links;
using Route127.Testing;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>What the frames of messages that are not complete cost, and what happens when there is no room for them.</summary>
public class PartialMessageMemoryTests
{
    private const int Overhead = IncomingLink.PartialOverhead;
    private const int Megabyte = 1024 * 1024;

    // Above the size of any frame, and below the limit of the connection.
    private const int FrameLength = 200_000;

    [Test]
    public async Task Counts_the_frames_as_they_arrive_until_the_message_is_complete()
    {
        var server = await new LinkServer().BeginAsync();
        var inbox = await server.OpenSenderAsync(0);
        long? usedDuringMessage = null;
        inbox.Received = () => usedDuringMessage = server.Memory.Used;

        await server.SendAsync(First(0, 0, 100));
        await server.ExpectNothingElseAsync();
        await Assert.That(server.Memory.Used).IsEqualTo(Overhead + 100);

        await server.SendAsync(Next(0, 50, more: true));
        await server.ExpectNothingElseAsync();
        await Assert.That(server.Memory.Used).IsEqualTo(Overhead + 150);

        await server.SendAsync(Next(0, 1, more: false));
        await server.Received.ReadAsync(AmqpDescriptor.Disposition);

        // The endpoint can then reserve the whole message.
        await Assert.That(usedDuringMessage).IsEqualTo(0);
        await Assert.That(server.Memory.Used).IsEqualTo(0);
        await Assert.That(inbox.Messages.Single().Payload.Length).IsEqualTo(151);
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
    public async Task Gives_everything_back_when_the_message_ends_in_another_way(string end)
    {
        var server = await new LinkServer { MaxMessageSize = 1000 }.BeginAsync();
        var inbox = await server.OpenSenderAsync(0);
        await server.SendAsync(First(0, 0, 100));
        await server.ExpectNothingElseAsync();
        await Assert.That(server.Memory.Used).IsGreaterThan(0);

        switch (end)
        {
            case "aborted":
                await server.SendAsync(Frames.Transfer(0, null, null, [], aborted: true));
                break;
            case "too large":
                await server.SendAsync(Next(0, 1000, more: true));
                break;
            case "invalid":
                await server.SendAsync(First(0, 1, 1));
                break;
            case "detach":
                await server.SendAsync(Frames.Detach(0));
                break;
            case "detach by server":
                inbox.Link.Detach(error: null);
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
        }

        await Eventually.IsTrueAsync(() => server.Memory.Used == 0);
        await Assert.That(server.Memory.Refusals.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Gives_everything_back_once_when_the_endpoint_fails()
    {
        var server = await new LinkServer().BeginAsync();
        var inbox = await server.OpenSenderAsync(0);
        inbox.Received = () => throw new InvalidOperationException("Test");

        await server.SendAsync(First(0, 0, 100), Next(0, 100, more: false));

        await server.Received.ReadAsync(AmqpDescriptor.Detach);
        await Assert.That(server.Memory.Used).IsEqualTo(0);
    }

    [Test]
    public async Task Refuses_a_message_that_does_not_fit_the_budget_after_its_last_frame()
    {
        // Others use the rest of the budget, in which the message would fit alone.
        var server = await new LinkServer { Memory = new FakeMemoryBudget { Limit = 10_000 } }.BeginAsync();
        const int Others = 10_000 - Overhead - 150;
        server.Memory.Add(Others);
        var inbox = await server.OpenSenderAsync(0);

        await server.SendAsync(First(0, 0, 100), Next(0, 100, more: true));

        // No answer before the last frame, but nothing is kept any more.
        await server.ExpectNothingElseAsync();
        await Assert.That((server.Memory.Used, server.Memory.Refusals.Count)).IsEqualTo(((long)Others, 0));

        // The rest would fit, but the message is no longer complete.
        await server.SendAsync(Next(0, 10, more: true), Next(0, 10, more: false));
        await ExpectRefusalAsync(server, 0);
        await Assert.That(server.Memory.Refusals.Single()).IsEqualTo(MemoryLimit.Budget);

        await server.SendAsync(First(0, 1, 100), Next(0, 50, more: false));
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition().First).IsEqualTo(1u);
        await Assert.That(inbox.Messages.Single().Payload.Length).IsEqualTo(150);
    }

    [Test]
    public async Task An_aborted_message_that_did_not_fit_is_not_a_refusal()
    {
        var server = await new LinkServer { Memory = new FakeMemoryBudget { Limit = 0 } }.BeginAsync();
        await server.OpenSenderAsync(0);

        await server.SendAsync(First(0, 0, 100), Frames.Transfer(0, null, null, [], aborted: true));

        await server.ExpectNothingElseAsync();
        await Assert.That(server.Memory.Refusals.Count).IsEqualTo(0);
    }

    // Without an outcome, the client can learn about the loss only from the end of the link.
    [Test]
    public async Task Detaches_the_link_when_a_settled_message_does_not_fit()
    {
        var server = await new LinkServer { Memory = new FakeMemoryBudget { Limit = 0 } }.BeginAsync();
        await server.OpenSenderAsync(0);

        await server.SendAsync(Frames.Transfer(0, 0, "t", [1], more: true, settled: true), Next(0, 1, more: false));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Detach)).Condition).IsEqualTo("test:busy");
        await server.ExpectNothingElseAsync();
    }

    [Test]
    public async Task A_link_that_ignores_the_budget_still_counts()
    {
        var server = await new LinkServer { IgnoresMemoryBudget = true, Memory = new FakeMemoryBudget { Limit = 0 } }.BeginAsync();
        var inbox = await server.OpenSenderAsync(0);

        await server.SendAsync(First(0, 0, 100));
        await server.ExpectNothingElseAsync();
        await Assert.That(server.Memory.Used).IsEqualTo(Overhead + 100);

        await server.SendAsync(Next(0, 1, more: false));
        await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await Assert.That(inbox.Messages.Count).IsEqualTo(1);
        await Assert.That(server.Memory.Used).IsEqualTo(0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task One_connection_can_have_8_MB_of_partial_messages_and_does_not_affect_another(bool ignoresBudget)
    {
        var memory = new FakeMemoryBudget();
        var server = await new LinkServer { Memory = memory, IgnoresMemoryBudget = ignoresBudget }.BeginAsync();
        var other = await new LinkServer { Memory = memory }.BeginAsync();
        await other.OpenSenderAsync(0);
        var links = (8 * Megabyte / (Overhead + FrameLength)) + 1;
        for (var handle = 0u; handle < links; handle++)
        {
            await server.OpenSenderAsync(handle);
            await server.SendAsync(First(handle, handle, FrameLength));
        }

        await server.ExpectNothingElseAsync();
        await Assert.That(memory.Used).IsEqualTo((links - 1) * (Overhead + FrameLength));

        // The last link had no room.
        var last = (uint)links - 1;
        await server.SendAsync(Next(last, 1, more: false));
        await ExpectRefusalAsync(server, last);
        await Assert.That(memory.Refusals.Single()).IsEqualTo(MemoryLimit.Connection);

        await other.SendAsync(First(0, 0, FrameLength), Next(0, 1, more: false));
        await other.Received.ReadAsync(AmqpDescriptor.Disposition);
        await Assert.That(other.Inboxes.Single().Messages.Count).IsEqualTo(1);

        // A message that is completed makes room on the same connection.
        await server.SendAsync(Next(0, 1, more: false));
        await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        await server.SendAsync(First(last, 1000, FrameLength), Next(last, 1, more: false));
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Disposition)).Disposition().First).IsEqualTo(1000u);
        await Assert.That(server.Inboxes.Last().Messages.Count).IsEqualTo(1);
    }

    [Test]
    [Arguments(1, ConnectionMemory.LowestMaxPartialBytes)]
    [Arguments(32, 4 * Megabyte)]
    [Arguments(64, 8 * Megabyte)]
    [Arguments(1_000, 8 * Megabyte)]
    public async Task The_limit_of_a_connection_depends_on_the_budget(int megabytes, int expected)
    {
        var memory = new ConnectionMemory(new SharedConnectionMemory(new FakeMemoryBudget { Limit = (long)megabytes * Megabyte }));

        await Assert.That(memory.MaxPartialBytes).IsEqualTo(expected);
        await Assert.That(memory.AddPartial(expected, ignoresBudget: true)).IsNull();
        await Assert.That(memory.AddPartial(1, ignoresBudget: true)).IsEqualTo(MemoryLimit.Connection);
    }

    [Test]
    public async Task All_connections_together_have_a_limit_that_leaves_each_a_small_amount()
    {
        var budget = new FakeMemoryBudget { Limit = 64 * Megabyte };
        var shared = new SharedConnectionMemory(budget);
        var first = new ConnectionMemory(shared);
        var second = new ConnectionMemory(shared);
        var third = new ConnectionMemory(shared);
        await Assert.That(first.AddPartial(8 * Megabyte, ignoresBudget: false)).IsNull();
        await Assert.That(second.AddPartial(8 * Megabyte, ignoresBudget: false)).IsNull();

        // Room for the largest message.
        await Assert.That(third.AddPartial(ConnectionMemory.LowestMaxPartialBytes, ignoresBudget: false)).IsNull();
        await Assert.That(third.AddPartial(1, ignoresBudget: false)).IsEqualTo(MemoryLimit.Connection);

        first.ReleasePartial(3 * Megabyte);
        await Assert.That(third.AddPartial(1, ignoresBudget: false)).IsNull();

        first.ReleasePartial(5 * Megabyte);
        second.ReleasePartial(8 * Megabyte);
        third.ReleasePartial(ConnectionMemory.LowestMaxPartialBytes + 1);
        await Assert.That((budget.Used, shared.IsFull)).IsEqualTo((0L, false));
    }

    [Test]
    public async Task Counts_the_id_of_a_transaction_once()
    {
        var server = await new LinkServer().BeginAsync();
        await server.OpenSenderAsync(0);
        byte[] state = [0x00, 0x53, 0x34, 0xc0, 0x06, 0x01, 0xa0, 0x03, 1, 2, 3];

        await server.SendAsync(
            Frames.Transfer(0, 0, "t", [1], more: true, state: state), Frames.Transfer(0, null, null, [1], more: true, state: state));

        await server.ExpectNothingElseAsync();
        await Assert.That(server.Memory.Used).IsEqualTo(Overhead + 2 + 3);
    }

    private static byte[] First(uint handle, uint id, int length) => Frames.Transfer(handle, id, "t", new byte[length], more: true);

    private static byte[] Next(uint handle, int length, bool more) => Frames.Transfer(handle, null, null, new byte[length], more: more);

    private static async Task ExpectRefusalAsync(LinkServer server, uint id)
    {
        var frame = await server.Received.ReadAsync(AmqpDescriptor.Disposition);
        var error = AmqpError.Decode(AmqpRejected.Decode(AmqpDisposition.Decode(frame.Body).State).Error);
        var condition = Encoding.ASCII.GetString(error.Condition);
        await Assert.That((frame.Disposition().First, condition)).IsEqualTo((id, "test:busy"));
    }
}

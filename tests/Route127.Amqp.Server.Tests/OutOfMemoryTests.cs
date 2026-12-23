using System.Buffers;
using System.IO.Pipelines;
using Route127.Amqp.Server.Links;
using Route127.Amqp.Server.Tests.Links;
using Route127.Testing;

namespace Route127.Amqp.Server.Tests;

/// <summary>
/// What a client loses when the server has no memory for an object. Each test throws the exception itself, at a place where the
/// server allocates, so none depends on the memory of the machine.
/// </summary>
/// <remarks>
/// No SDK has tests for this. That a session can end with an error while its connection stays is in part 2, section 2.5.4, of the
/// AMQP specification.
/// </remarks>
public class OutOfMemoryTests
{
    private const string Condition = "amqp:internal-error";

    [Test]
    public async Task Refuses_only_the_session_that_cannot_be_created()
    {
        var sessions = 0;
        var connection = await TestConnection.BeginAsync(session =>
            ++sessions == 2 ? throw new OutOfMemoryException() : new RecordingHandler(session));

        // The client can send all of this before it has an answer.
        await connection.SendAsync(
            Frames.Begin(1, handleMax: 7), Frames.Attach(0, channel: 1), Frames.Transfer(0, channel: 1), Frames.Flow(echo: true, channel: 1));

        var begin = await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        await Assert.That(begin.Channel).IsEqualTo((ushort)1);
        await Assert.That(begin.Begin()).IsEqualTo(new BeginFields(1, 1, 65_536, 65_536, 7));
        var end = await connection.Received.ReadAsync(AmqpDescriptor.End);
        await Assert.That(end.Channel).IsEqualTo((ushort)1);
        await Assert.That(end.Condition).IsEqualTo(Condition);
        await connection.SynchronizeAsync();
        await Assert.That(connection.Host.SessionCount).IsEqualTo(1);

        // The channel can be used again after the client's end, which gets no second answer.
        await connection.SendAsync(Frames.End(1), Frames.Begin(1));
        await Assert.That((await connection.Received.ReadAsync()).Code).IsEqualTo(AmqpDescriptor.Begin);
        await Assert.That(connection.Host.SessionCount).IsEqualTo(2);
    }

    [Test]
    public async Task Can_close_the_connection_while_a_session_is_refused()
    {
        var connection = await TestConnection.OpenAsync(_ => throw new OutOfMemoryException());
        await connection.SendAsync(Frames.Begin());
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        await connection.Received.ReadAsync(AmqpDescriptor.End);

        await connection.SendAsync(Frames.Close());

        await Assert.That((await connection.Received.ReadAsync(AmqpDescriptor.Close)).Condition).IsNull();
        await connection.WaitForCompletionAsync();
    }

    [Test]
    [Arguments("attach")]
    [Arguments("flow")]
    [Arguments("transfer")]
    [Arguments("disposition")]
    [Arguments("detach")]
    public async Task Ends_only_the_session_whose_frame_fails(string name)
    {
        var handlers = new List<RecordingHandler>();
        var connection = await TestConnection.BeginAsync(session =>
        {
            handlers.Add(new RecordingHandler(session)
            {
                Attached = link =>
                {
                    if (name == "attach" && link.Handle == 1)
                    {
                        throw new OutOfMemoryException();
                    }

                    link.Handling = frame =>
                    {
                        if (frame == name)
                        {
                            throw new OutOfMemoryException();
                        }
                    };
                },
                Disposing = () => throw new OutOfMemoryException(),
            });
            return handlers[^1];
        });
        await connection.SendAsync(Frames.Begin(1), Frames.Attach(0, channel: 1));
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);

        await connection.SendAsync(name switch
        {
            "attach" => Frames.Attach(1, channel: 1),
            "flow" => Frames.Flow(handle: 0, channel: 1),
            "transfer" => Frames.Transfer(0, channel: 1),
            "disposition" => Frames.Disposition(0, channel: 1),
            _ => Frames.Detach(0, channel: 1),
        });

        var end = await connection.Received.ReadAsync(AmqpDescriptor.End);
        await Assert.That(end.Channel).IsEqualTo((ushort)1);
        await Assert.That(end.Condition).IsEqualTo(Condition);

        // The link is told also when it had left the table of the session.
        await Assert.That(handlers[1].Links.First().EndCalls).IsEqualTo(1);
        await connection.SynchronizeAsync();
        await Assert.That(handlers[0].Session.IsEnded).IsFalse();
        await connection.SendAsync(Frames.End(1), Frames.Begin(1));
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
    }

    [Test]
    public async Task Ends_only_the_session_whose_queued_work_fails_and_does_the_rest()
    {
        var handlers = new List<RecordingHandler>();
        var connection = await TestConnection.BeginAsync(session =>
        {
            handlers.Add(new RecordingHandler(session));
            return handlers[^1];
        });
        await connection.SendAsync(Frames.Begin(1));
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        var hasRun = false;

        // The work queues more work, so all of it is there before the first failure.
        handlers[0].Session.RunOnReadLoop(() =>
        {
            handlers[1].Session.RunOnReadLoop(() => throw new OutOfMemoryException());
            handlers[0].Session.RunOnReadLoop(() => hasRun = true);
        });

        var end = await connection.Received.ReadAsync(AmqpDescriptor.End);
        await Assert.That(end.Channel).IsEqualTo((ushort)1);
        await Assert.That(end.Condition).IsEqualTo(Condition);
        await connection.SynchronizeAsync();
        await Assert.That(hasRun).IsTrue();
    }

    [Test]
    public async Task Ends_only_the_session_of_a_frame_that_cannot_be_copied()
    {
        var connection = await BeginInPiecesAsync();
        await connection.SendAsync(Frames.Begin(1));
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        var rent = connection.Host.RentFrame;
        FailCopies(connection);

        await connection.SendAsync(Frames.Attach(0, channel: 1));

        var end = await connection.Received.ReadAsync(AmqpDescriptor.End);
        await Assert.That(end.Channel).IsEqualTo((ushort)1);
        await Assert.That(end.Condition).IsEqualTo(Condition);
        connection.Host.RentFrame = rent;
        await connection.SynchronizeAsync();
    }

    // Nothing answers these if only a session ends.
    [Test]
    [Arguments("begin")]
    [Arguments("end")]
    [Arguments("close")]
    public async Task Closes_the_connection_when_a_frame_cannot_be_copied_that_is_not_about_a_running_session(string name)
    {
        var connection = await BeginInPiecesAsync();
        FailCopies(connection);

        await connection.SendAsync(name switch
        {
            "begin" => Frames.Begin(1),
            "end" => Frames.End(),
            _ => Frames.Close(),
        });

        await connection.ExpectCloseAsync(Condition);
    }

    // Another exception is an error in the server, so nothing is known about what it left behind.
    [Test]
    public async Task Closes_the_connection_for_another_exception()
    {
        var connection = await TestConnection.BeginAsync(session => new RecordingHandler(session)
        {
            Disposing = () => throw new InvalidOperationException("test"),
        });

        await connection.SendAsync(Frames.Disposition(0));

        await connection.ExpectCloseAsync(Condition);
    }

    [Test]
    public async Task Closes_the_connection_when_memory_runs_out_while_a_session_ends()
    {
        // The session has already ended when the exception arrives, so ending it cannot be the answer.
        var connection = await TestConnection.BeginAsync(session => new RecordingHandler(session)
        {
            Disposing = () =>
            {
                session.End(error: null);
                throw new OutOfMemoryException();
            },
        });

        await connection.SendAsync(Frames.Disposition(0));

        await connection.Received.ReadAsync(AmqpDescriptor.End);
        await connection.ExpectCloseAsync(Condition);
    }

    [Test]
    public async Task Gives_back_what_the_links_and_messages_of_the_session_have_used()
    {
        var server = await new LinkServer { AcceptsAtOnce = false, Credit = 1000 }.BeginAsync();
        await server.SendAsync(Frames.Begin(1));
        await server.Received.ReadAsync(AmqpDescriptor.Begin);

        // One message is not complete, 200 have no outcome, and 200 are with the client.
        var inbox = await server.OpenSenderAsync(0);
        var partial = await server.OpenSenderAsync(1);
        var feed = await server.OpenReceiverAsync(2);
        await server.SendAsync(Frames.Transfer(1, 1000, "p", new byte[100], more: true));
        await server.SendAsync([.. Enumerable.Range(0, 200).Select(i => Frames.Transfer(0, (uint)i, "t", [1]))]);
        await server.SendAsync(Frames.Credit(2, credit: 200));
        feed.Add([.. Enumerable.Range(0, 200).Select(i => $"m{i}")]);
        for (var i = 0; i < 200; i++)
        {
            await server.Received.ReadAsync(AmqpDescriptor.Transfer);
        }

        await Assert.That(server.Memory.Used).IsGreaterThan(0);

        server.Sessions.First().RunOnReadLoop(() => throw new OutOfMemoryException());

        var end = await server.Received.ReadAsync(AmqpDescriptor.End);
        await Assert.That(end.Channel).IsEqualTo((ushort)0);
        await Assert.That(end.Condition).IsEqualTo(Condition);
        await Assert.That(server.Memory.Used).IsEqualTo(0);
        await Assert.That((inbox.DetachedCalls, partial.DetachedCalls, feed.DetachedCalls)).IsEqualTo((1, 1, 1));
        await Assert.That(server.Connection.Host.GetLinkCount(LinkDirection.Incoming)).IsEqualTo(0);
        await Assert.That(server.Connection.Host.GetLinkCount(LinkDirection.Outgoing)).IsEqualTo(0);
        await server.SendAsync(Frames.Flow(echo: true, channel: 1));
        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.Flow)).Channel).IsEqualTo((ushort)1);
    }

    // The resolver answers at once, so the endpoint exists before the session knows the link.
    [Test]
    public async Task Releases_an_endpoint_whose_attach_fails_afterwards()
    {
        var endpoint = new RecordingOutgoingLink();
        var server = await new LinkServer
        {
            Answer = (_, _) => new(new LinkAttachResult { Outgoing = endpoint, EncodedFilter = new FailingMemory().Memory }),
        }.BeginAsync();

        await server.SendAsync(Frames.Attach(0, isReceiver: true));

        await Assert.That((await server.Received.ReadAsync(AmqpDescriptor.End)).Condition).IsEqualTo(Condition);
        await Assert.That(endpoint.DetachedCalls).IsEqualTo(1);
    }

    /// <summary>
    /// Creates a connection with a session on channel 0, on which every frame arrives in several pieces and so needs a copy.
    /// </summary>
    private static Task<TestConnection> BeginInPiecesAsync() =>
        TestConnection.BeginAsync(session => new RecordingHandler(session), new PipeOptions(new OneBytePool(), minimumSegmentSize: 1));

    private static void FailCopies(TestConnection connection) => connection.Host.RentFrame = _ => throw new OutOfMemoryException();

    /// <summary>Makes a pipe store each byte in a segment of its own.</summary>
    private sealed class OneBytePool : MemoryPool<byte>
    {
        public override int MaxBufferSize => 1;

        public override IMemoryOwner<byte> Rent(int minBufferSize = -1) => new Block();

        protected override void Dispose(bool disposing)
        {
        }

        private sealed class Block : IMemoryOwner<byte>
        {
            public Memory<byte> Memory { get; } = new byte[1];

            public void Dispose()
            {
            }
        }
    }

    /// <summary>Memory that cannot be read.</summary>
    private sealed class FailingMemory : MemoryManager<byte>
    {
        public override Span<byte> GetSpan() => throw new OutOfMemoryException();

        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();

        public override void Unpin()
        {
        }

        public override Memory<byte> Memory => CreateMemory(1);

        protected override void Dispose(bool disposing)
        {
        }
    }
}

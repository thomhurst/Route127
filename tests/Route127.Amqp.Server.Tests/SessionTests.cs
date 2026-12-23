using System.Runtime.CompilerServices;

namespace Route127.Amqp.Server.Tests;

/// <summary>Begin, end, channels, incoming windows and session errors.</summary>
/// <remarks>
/// In the comments, Qpid is https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport
/// and AMQPNetLite is https://github.com/Azure/amqpnetlite/blob/ce7890743859d5d6a414ef83fe3979014ccb7737/test/Common
/// </remarks>
public class SessionTests
{
    // Same scenario as successfulBegin in Qpid/session/BeginTest.java#L80.
    [Test]
    [Arguments((ushort)0, uint.MaxValue, 4999u)]
    [Arguments((ushort)37, 7u, 7u)]
    [Arguments((ushort)4999, 262_143u, 4999u)]
    public async Task Answers_begin_and_end(ushort channel, uint handleMax, uint expectedHandleMax)
    {
        var connection = await TestConnection.OpenAsync();

        await connection.SendAsync(Frames.Begin(channel, handleMax: handleMax), Frames.End(channel));

        var begin = await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        var end = await connection.Received.ReadAsync(AmqpDescriptor.End);
        await Assert.That(begin.Begin()).IsEqualTo(new BeginFields(channel, 1, 65_536, 65_536, expectedHandleMax));
        await Assert.That(end.Channel).IsEqualTo(begin.Channel);
        await Assert.That(end.Condition).IsNull();
    }

    // Same scenario as channelMax in Qpid/session/BeginTest.java#L106.
    [Test]
    [Arguments((ushort)65_535, (ushort)5000)]
    [Arguments((ushort)5, (ushort)6)]
    public async Task Closes_the_connection_for_a_channel_above_the_agreed_maximum(ushort clientMax, ushort channel)
    {
        var connection = await TestConnection.OpenAsync(open: Frames.Open(channelMax: clientMax));

        await connection.SendAsync(Frames.Begin(channel));

        await connection.ExpectCloseAsync("amqp:connection:framing-error");
    }

    [Test]
    public async Task Closes_the_connection_for_a_second_begin_on_a_channel()
    {
        var connection = await TestConnection.BeginAsync();

        await connection.SendAsync(Frames.Begin());

        await connection.ExpectCloseAsync("amqp:connection:framing-error");
    }

    // Microsoft's AMQP library ignores it too:
    // https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/AmqpConnection.cs#L589-L601
    [Test]
    public async Task Ignores_a_detach_after_the_session_has_ended()
    {
        var connection = await TestConnection.BeginAsync();
        await connection.SendAsync(Frames.Begin(1));
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);

        await connection.SendAsync(Frames.End(), Frames.Detach(0));
        await connection.Received.ReadAsync(AmqpDescriptor.End);

        // The other session still works, and so does the channel.
        await connection.SendAsync(Frames.Flow(echo: true, channel: 1), Frames.Begin());
        await Assert.That((await connection.Received.ReadAsync(AmqpDescriptor.Flow)).Channel).IsEqualTo((ushort)1);
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
    }

    [Test]
    public async Task Closes_the_connection_for_any_other_frame_on_a_channel_without_a_session()
    {
        var connection = await TestConnection.BeginAsync();

        await connection.SendAsync(Frames.End(), Frames.Attach(0));
        await connection.Received.ReadAsync(AmqpDescriptor.End);

        await connection.ExpectCloseAsync("amqp:connection:framing-error");
    }

    // Go opens a session for every token that it sends.
    [Test]
    public async Task Can_open_and_close_100_000_sessions()
    {
        const int Batch = 100;
        var released = new List<WeakReference>();
        var connection = await TestConnection.OpenAsync(session =>
        {
            if (released.Count < 1000)
            {
                released.Add(new WeakReference(session));
            }

            return TestConnection.RefuseLinks(session);
        });
        var requests = Enumerable.Range(0, Batch)
            .SelectMany(i => new[] { Frames.Begin((ushort)(i % 3)), Frames.End((ushort)(i % 3)) })
            .ToArray();

        for (var i = 0; i < 100_000 / Batch; i++)
        {
            await connection.SendAsync(requests);
            for (var j = 0; j < Batch; j++)
            {
                await connection.Received.ReadAsync(AmqpDescriptor.Begin);
                await connection.Received.ReadAsync(AmqpDescriptor.End);
            }
        }

        // The connection is still in use, so only the sessions themselves can keep each other alive.
        await Eventually.IsTrueAsync(() =>
        {
            GC.Collect();
            return released.Count(session => session.IsAlive) <= 1;
        });
        await connection.SendAsync(Frames.Close());
        await connection.Received.ReadAsync(AmqpDescriptor.Close);
    }

    // Same scenario as sessionEchoFlow in Qpid/link/FlowTest.java#L89.
    [Test]
    public async Task Answers_an_echo_request_with_every_window_field_and_no_echo()
    {
        var connection = await TestConnection.BeginAsync();

        await connection.SendAsync(Frames.Flow(echo: true, nextIncomingId: null, nextOutgoingId: 0, incomingWindow: 1));

        var flow = (await connection.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();
        await Assert.That(flow).IsEqualTo(new FlowFields(0, 65_536, 1, 65_536, null, null, null, Drain: false, Echo: false));
    }

    [Test]
    public async Task Does_not_answer_a_flow_without_echo()
    {
        var connection = await TestConnection.BeginAsync();

        await connection.SendAsync(Frames.Flow(nextOutgoingId: 5), Frames.Flow(echo: true, nextOutgoingId: 7));

        await Assert.That((await connection.Received.ReadAsync(AmqpDescriptor.Flow)).Flow().NextIncomingId).IsEqualTo(7u);
    }

    [Test]
    [Arguments(0u)]
    [Arguments(uint.MaxValue - 10)]
    public async Task Renews_the_window_after_half_of_it_also_when_the_ids_wrap(uint firstId)
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(
            session => handler = new RecordingHandler(session), begin: Frames.Begin(nextOutgoingId: firstId));
        await connection.SendAsync(Frames.Attach(0));

        var transfers = Enumerable.Repeat(Frames.Transfer(0), 32_768).ToArray();
        await connection.SendAsync(transfers);
        var first = (await connection.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();
        await connection.SendAsync(transfers);
        var second = (await connection.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();

        await Assert.That(first).IsEqualTo(
            new FlowFields(unchecked(firstId + 32_768), 65_536, 1, 65_536, null, null, null, Drain: false, Echo: false));
        await Assert.That(second.NextIncomingId).IsEqualTo(unchecked(firstId + 65_536));
        await Assert.That(handler!.Links.Single().Transfers).IsEqualTo(65_536);
    }

    // The Python SDK adds one to its count for each delivery and not for each frame:
    // https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_pyamqp/session.py#L315-L317
    [Test]
    public async Task Keeps_the_session_of_a_client_that_counts_deliveries_instead_of_frames()
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session));
        await connection.SendAsync(Frames.Attach(0));

        for (var delivery = 0u; delivery < 10; delivery++)
        {
            await connection.SendAsync(
                Frames.Transfer(0, delivery, more: true),
                Frames.Transfer(0, delivery, more: true),
                Frames.Transfer(0, delivery),
                Frames.Flow(echo: true, nextOutgoingId: delivery + 1));
            var flow = (await connection.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();
            await Assert.That(flow.NextIncomingId).IsEqualTo(delivery + 1);
        }

        await Assert.That(handler!.Links.Single().Transfers).IsEqualTo(30);
    }

    [Test]
    public async Task Accepts_transfers_beyond_the_window()
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session));

        // One write, so the client cannot have seen a new window.
        await connection.SendAsync([Frames.Attach(0), .. Enumerable.Repeat(Frames.Transfer(0), 70_000), Frames.Flow(echo: true, nextOutgoingId: 3)]);

        await connection.Received.ReadAsync(AmqpDescriptor.Flow);
        await connection.Received.ReadAsync(AmqpDescriptor.Flow);
        await Assert.That((await connection.Received.ReadAsync(AmqpDescriptor.Flow)).Flow().NextIncomingId).IsEqualTo(3u);
        await Assert.That(handler!.Links.Single().Transfers).IsEqualTo(70_000);
    }

    public static IEnumerable<Func<(string Name, byte[] Frame, string Condition)>> SessionErrors() =>
    [
        () => ("flow", Frames.Flow(handle: 5), "amqp:session:unattached-handle"),
        () => ("transfer", Frames.Transfer(5), "amqp:session:unattached-handle"),
        () => ("detach", Frames.Detach(5), "amqp:session:unattached-handle"),
        () => ("attach", Frames.Attach(0), "amqp:session:handle-in-use"),
    ];

    [Test]
    [MethodDataSource(nameof(SessionErrors))]
    public async Task Ends_only_the_session_for_a_wrong_handle(string name, byte[] frame, string condition)
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler ??= new RecordingHandler(session));
        await connection.SendAsync(Frames.Attach(0), frame);

        var end = await connection.Received.ReadAsync(AmqpDescriptor.End);
        await Assert.That(end.Condition).IsEqualTo(condition).Because(name);

        // Until the client's end arrives, everything on the channel is ignored, also what would be an error otherwise.
        await connection.SendAsync(Frames.Attach(9), Frames.Transfer(5), Frames.Flow(echo: true), Frames.Begin(), Frames.End(), Frames.Begin());
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        await Assert.That(handler!.Links.Single().EndCalls).IsEqualTo(1);
    }

    [Test]
    [Arguments(3u, 4u)]
    [Arguments(uint.MaxValue, 5000u)]
    public async Task Closes_the_connection_for_a_handle_above_the_agreed_maximum(uint clientMax, uint handle)
    {
        var connection = await TestConnection.BeginAsync(begin: Frames.Begin(handleMax: clientMax));

        await connection.SendAsync(Frames.Attach(handle));

        await connection.ExpectCloseAsync("amqp:connection:framing-error");
    }

    [Test]
    public async Task Ends_only_the_session_that_attaches_more_links_than_the_connection_can_have()
    {
        // The limit is 10,000 links. Two sessions with every handle in use reach it.
        var handlers = new List<RecordingHandler>();
        var connection = await TestConnection.BeginAsync(session =>
        {
            handlers.Add(new RecordingHandler(session));
            return handlers[^1];
        });
        await connection.SendAsync(Frames.Begin(1), Frames.Begin(2));
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        await connection.SendAsync([.. Enumerable.Range(0, 10_000).Select(i => Frames.Attach((uint)(i % 5000), channel: (ushort)(i / 5000)))]);

        // A detach makes room for one link, but not for two.
        await connection.SendAsync(Frames.Detach(0), Frames.Attach(0, channel: 2), Frames.Attach(1, channel: 2));
        var end = await connection.Received.ReadAsync(AmqpDescriptor.End);
        await Assert.That(end.Channel).IsEqualTo((ushort)2);
        await Assert.That(end.Condition).IsEqualTo("amqp:resource-limit-exceeded");

        await Assert.That(handlers[2].Links.Single().EndCalls).IsEqualTo(1);

        // The link of the ended session no longer counts, and neither do those of a session that the client ends.
        await connection.SendAsync(Frames.Attach(0), Frames.End(1), Frames.End(2), Frames.Begin(1));
        await connection.Received.ReadAsync(AmqpDescriptor.End);
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        await connection.SendAsync([.. Enumerable.Range(0, 5000).Select(i => Frames.Attach((uint)i, channel: 1))]);
        await connection.SynchronizeAsync();
        await Assert.That(handlers[3].Links.Count).IsEqualTo(5000);
        await Assert.That(handlers[3].Session.IsEnded).IsFalse();
        await Assert.That(handlers[0].Session.IsEnded).IsFalse();
    }

    public static IEnumerable<Func<(string Name, byte[] Frame, ulong Answer, string? Condition)>> Ends() =>
    [
        () => ("end", Frames.End(), AmqpDescriptor.End, null),
        () => ("close", Frames.Close(), AmqpDescriptor.Close, null),
        () => ("session error", Frames.Transfer(4999), AmqpDescriptor.End, "amqp:session:unattached-handle"),
        () => ("connection error", Frames.Open(), AmqpDescriptor.Close, "amqp:illegal-state"),
    ];

    // The client can continue on another connection as soon as it has the frame, so the links must have let go by then.
    [Test]
    [MethodDataSource(nameof(Ends))]
    public async Task Tells_every_link_before_the_client_sees_the_end(string name, byte[] frame, ulong answer, string? condition)
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session));
        await connection.SendAsync(Frames.Attach(0), Frames.Attach(1), Frames.Attach(2));
        await connection.SynchronizeAsync();
        var reading = connection.Received.ReadAsync(answer);

        // Stays true when the client has the answer before the callback is done.
        var isEarly = true;
        var links = handler!.Links.ToArray();
        links[0].Ended = () => throw new InvalidOperationException("ended");
        links[1].Ended = () => isEarly = reading.Wait(TestConnection.EarlyFrameLimit);

        await connection.SendAsync(frame);

        var received = await reading;
        var calls = string.Join(' ', links.Select(link => link.EndCalls));
        await Assert.That(received.Condition).IsEqualTo(condition).Because(name);
        await Assert.That(isEarly).IsFalse().Because(name);
        await Assert.That(calls).IsEqualTo("1 1 1").Because(name);
    }

    // Same scenario as CloseSessionWithDetachTest in AMQPNetLite/ProtocolTests.cs#L674 and CloseConnectionWithEndTest in L639, where
    // frames cross. After its end, the client may use the channel again at once.
    [Test]
    public async Task Ends_all_links_with_the_session_and_reuses_the_channel()
    {
        var handlers = new List<RecordingHandler>();
        var connection = await TestConnection.BeginAsync(session =>
        {
            handlers.Add(new RecordingHandler(session));
            return handlers[^1];
        });

        await connection.SendAsync(Frames.Attach(0), Frames.Attach(1), Frames.Detach(1), Frames.End(), Frames.Begin(), Frames.Attach(0));
        await connection.Received.ReadAsync(AmqpDescriptor.End);
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);

        // A late answer for the first session must not reach the second one, which has the same channel.
        handlers[0].Session.TrySend(new AmqpDisposition { First = 1 });
        handlers[0].Session.Outbox.SendFlow(handlers[0].Session.Window, new LinkFlow(0, 0, 10, Drain: false));
        await connection.SynchronizeAsync();

        await Assert.That(string.Join(' ', handlers[0].Links.SelectMany(link => link.Calls))).IsEqualTo("ended detach");
        await Assert.That(handlers[1].Links.Single().EndCalls).IsEqualTo(0);
    }

    [Test]
    public async Task Ends_the_session_with_an_error_that_the_handler_chooses_during_an_attach()
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session)
        {
            Attached = link => link.Owner.End(new AmqpErrorInfo("amqp:not-allowed", null)),
        });

        await connection.SendAsync(Frames.Attach(0));

        await Assert.That((await connection.Received.ReadAsync(AmqpDescriptor.End)).Condition).IsEqualTo("amqp:not-allowed");
        await connection.SendAsync(Frames.End(), Frames.Begin());
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        await Assert.That(handler!.Session.IsEnded).IsFalse();
    }

    [Test]
    public async Task Passes_link_frames_to_the_handler()
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session));

        await connection.SendAsync(Frames.Attach(4), Frames.Flow(handle: 4), Frames.Transfer(4), Frames.Disposition(12), Frames.Detach(4));
        await connection.SynchronizeAsync();

        await Assert.That(string.Join(' ', handler!.Links.Single().Calls)).IsEqualTo("flow detach");
        await Assert.That(handler.Links.Single().Transfers).IsEqualTo(1);
        await Assert.That(handler.Dispositions.Single()).IsEqualTo(12u);
    }

    [Test]
    public async Task Runs_work_from_other_threads_on_the_read_loop()
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session));

        // The client sends nothing, so the read loop has to be woken.
        handler!.Session.RunOnReadLoop(() => handler.Session.End(new AmqpErrorInfo("amqp:not-allowed", null)));

        await Assert.That((await connection.Received.ReadAsync(AmqpDescriptor.End)).Condition).IsEqualTo("amqp:not-allowed");
    }

    // The broker can keep a session for longer than its connection, so work that never runs must not stay in memory.
    [Test]
    public async Task Drops_work_that_arrives_after_the_connection_has_ended()
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session));
        await connection.SendAsync(Frames.Close());
        await connection.WaitForCompletionAsync();
        var hasRun = new StrongBox<bool>();

        var work = AddWork(handler!.Session, hasRun);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        await Assert.That(work.IsAlive).IsFalse();
        await Assert.That(hasRun.Value).IsFalse();
        GC.KeepAlive(handler);

        // A separate method, so that no local variable keeps the action.
        [MethodImpl(MethodImplOptions.NoInlining)]
        static WeakReference AddWork(AmqpSession session, StrongBox<bool> hasRun)
        {
            Action action = () => hasRun.Value = true;
            session.RunOnReadLoop(action);
            return new WeakReference(action);
        }
    }
}

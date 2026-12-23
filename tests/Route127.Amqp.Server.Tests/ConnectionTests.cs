using Route127.Testing;

namespace Route127.Amqp.Server.Tests;

/// <summary>Frames, open, heartbeats and close.</summary>
/// <remarks>
/// In the comments, Qpid is https://github.com/apache/qpid-broker-j/blob/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0/transport
/// and AMQPNetLite is https://github.com/Azure/amqpnetlite/blob/ce7890743859d5d6a414ef83fe3979014ccb7737/test/Common
/// </remarks>
public class ConnectionTests
{
    // Same scenario as successfulOpen in Qpid/connection/OpenTest.java#L89.
    [Test]
    public async Task Sends_its_limits_in_the_open_frame()
    {
        var connection = new TestConnection();

        await connection.SendAsync(Frames.AmqpHeader, Frames.Open(hostname: "any-host:1234"));

        await connection.Received.ReadBytesAsync(8);
        var frame = await connection.Received.ReadAsync(AmqpDescriptor.Open);
        await Assert.That(frame.Channel).IsEqualTo((ushort)0);
        await Assert.That(frame.Size).IsLessThanOrEqualTo(512);
        await Assert.That(DescribeOpen(frame)).IsEqualTo("32 False 262144 4999 120000 product=Test version=1.2.3");
    }

    [Test]
    public async Task Every_server_has_its_own_container_id()
    {
        var ids = new List<string>();
        for (var i = 0; i < 2; i++)
        {
            var connection = new TestConnection();
            await connection.SendAsync(Frames.AmqpHeader, Frames.Open());
            await connection.Received.ReadBytesAsync(8);
            ids.Add(Convert.ToHexString(AmqpOpen.Decode((await connection.Received.ReadAsync(AmqpDescriptor.Open)).Body).ContainerId));
        }

        await Assert.That(ids[0]).IsNotEqualTo(ids[1]);
    }

    [Test]
    public async Task Rejects_an_identity_that_does_not_fit_into_the_open_frame()
    {
        await Assert.That(() => new AmqpConnectionHost(
            new AmqpServerIdentity(new string('p', 300), "1"), FakeLinkEndpointResolver.Refusing(default), new FakeMemoryBudget(), TimeProvider.System, Microsoft.Extensions.Logging.Abstractions.NullLogger<AmqpConnectionHost>.Instance))
            .Throws<ArgumentException>();
    }

    // The open frame is also part of the answer to an invalid first frame, so it must fit before the client has sent its limit.
    [Test]
    public async Task The_longest_accepted_identity_fits_into_the_open_frame()
    {
        var length = 256;
        while (!IsAccepted(length))
        {
            length--;
        }

        var connection = new TestConnection(identity: new AmqpServerIdentity(new string('p', length), "1"));
        await connection.SendAsync(Frames.AmqpHeader, Frames.Begin());

        await connection.Received.ReadBytesAsync(8);
        await Assert.That((await connection.Received.ReadAsync(AmqpDescriptor.Open)).Size).IsLessThanOrEqualTo(512);
        await connection.ExpectCloseAsync("amqp:illegal-state");

        static bool IsAccepted(int length)
        {
            try
            {
                _ = new TestConnection(identity: new AmqpServerIdentity(new string('p', length), "1"));
                return true;
            }
            catch (ArgumentException)
            {
                return false;
            }
        }
    }

    public static IEnumerable<Func<(byte[] Frame, string Condition)>> InvalidOpens() =>
    [
        // Same scenario as failOpenOnChannelNotZero in Qpid/connection/OpenTest.java#L153.
        () => (Frames.Open(channel: 1), "amqp:connection:framing-error"),
        // Same scenario as openWithMaxFrameSizeBelowMinimum in Qpid/connection/OpenTest.java#L183, with the condition of issue #8.
        () => (Frames.Open(maxFrameSize: 511), "amqp:invalid-field"),
        () => (Frames.Open(maxFrameSize: 0), "amqp:invalid-field"),
        () => (Frames.Begin(), "amqp:illegal-state"),
        // Without a minimum, a client could make the server send an empty frame every millisecond.
        () => (Frames.Open(idleTimeOut: 1), "amqp:not-allowed"),
        () => (Frames.Open(idleTimeOut: 4_999), "amqp:not-allowed"),
    ];

    [Test]
    [MethodDataSource(nameof(InvalidOpens))]
    public async Task Answers_an_invalid_open_with_open_and_close(byte[] frame, string condition)
    {
        var connection = new TestConnection();

        await connection.SendAsync(Frames.AmqpHeader, frame);

        await connection.Received.ReadBytesAsync(8);
        await connection.Received.ReadAsync(AmqpDescriptor.Open);
        await connection.ExpectCloseAsync(condition);
        await connection.SendAsync(Frames.Close());
        await connection.WaitForCompletionAsync();
    }

    [Test]
    public async Task Refuses_a_second_open()
    {
        var connection = await TestConnection.OpenAsync();

        await connection.SendAsync(Frames.Open());

        await connection.ExpectCloseAsync("amqp:illegal-state");
    }

    [Test]
    public async Task Accepts_a_first_open_of_the_maximum_size()
    {
        var connection = new TestConnection();
        var length = AmqpConnection.MaxFrameSize - Frames.Open(hostname: new string('h', 70_000)).Length + 70_000;
        var open = Frames.Open(hostname: new string('h', length));

        await connection.SendAsync(Frames.AmqpHeader, open);

        await Assert.That(open.Length).IsEqualTo(262_144);
        await connection.Received.ReadBytesAsync(8);
        await connection.Received.ReadAsync(AmqpDescriptor.Open);
        await connection.SendAsync(Frames.Close());
        await connection.Received.ReadAsync(AmqpDescriptor.Close);
    }

    // The transport may hold less than one frame: a pipe counts bytes as read once they are examined, so the client can go on.
    [Test]
    [Arguments(65_536)]
    [Arguments(1_024)]
    public async Task Receives_a_frame_that_is_larger_than_the_transport_holds(int pauseThreshold)
    {
        var connection = await TestConnection.BeginAsync(
            pipeOptions: new(pauseWriterThreshold: pauseThreshold, resumeWriterThreshold: pauseThreshold / 2));
        var frame = Frames.Raw(new byte[AmqpConnection.MaxFrameSize - 8]);

        foreach (var part in frame.Chunk(1_000))
        {
            await connection.SendAsync(part);
        }

        // The body is not a performative, so the answer proves that the whole frame arrived.
        await connection.ExpectCloseAsync("amqp:decode-error");
    }

    // Same scenario as openWithMaxFrameOfMinimum in Qpid/connection/OpenTest.java#L205, ConnectionMaxFrameSizeTest in
    // AMQPNetLite/ProtocolTests.cs#L61, and TestConnSmallFrames in
    // https://github.com/Azure/go-amqp/blob/99c560aeb8f6de0796d00a32490ee551bee22dfd/conn_test.go#L1162.
    [Test]
    public async Task Never_sends_a_frame_that_is_larger_than_the_client_accepts()
    {
        var connection = await TestConnection.OpenAsync(open: Frames.Open(maxFrameSize: 512));

        // The answer repeats the name and the target of the client.
        await connection.SendAsync(Frames.Begin(), Frames.Attach(0, isReceiver: true, name: new string('n', 200), address: new string('a', 200)));
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        var attach = await connection.Received.ReadAsync(AmqpDescriptor.Attach);
        await connection.Received.ReadAsync(AmqpDescriptor.Detach);
        await connection.SendAsync(Frames.Attach(1, isReceiver: true, name: new string('n', 200), address: new string('a', 300)));
        var end = await connection.Received.ReadAsync(AmqpDescriptor.End);

        await Assert.That(attach.Size).IsLessThanOrEqualTo(512);
        await Assert.That(end.Condition).IsEqualTo("amqp:frame-size-too-small");
    }

    public static IEnumerable<Func<(string Name, byte[] Frame, string Condition)>> InvalidFrames() =>
    [
        () => ("size below 8", Frames.Raw([], size: 7), "amqp:connection:framing-error"),
        () => ("size zero", Frames.Raw([], size: 0), "amqp:connection:framing-error"),
        () => ("data offset below 2", Frames.Raw([], dataOffset: 1), "amqp:connection:framing-error"),
        () => ("data offset beyond the size", Frames.Raw([0, 0], dataOffset: 3), "amqp:connection:framing-error"),
        // Only the header is sent, so the answer proves that the server does not wait for the rest.
        () => ("size above our maximum", Frames.Raw([], size: 262_145), "amqp:connection:framing-error"),
        () => ("size above the range of int", Frames.Raw([], size: uint.MaxValue), "amqp:connection:framing-error"),
        () => ("unknown type", Frames.Raw([], type: 2), "amqp:connection:framing-error"),
        () => ("SASL after SASL", Frames.SaslInit("ANONYMOUS"), "amqp:connection:framing-error"),
        () => ("body is not a described value", Frames.Raw([0x40]), "amqp:decode-error"),
        () => ("unknown performative", Frames.Raw([0x00, 0x53, 0x19, 0x45]), "amqp:decode-error"),
        () => ("mandatory field missing", Frames.Raw([0x00, 0x53, 0x11, 0x45]), "amqp:decode-error"),
        () => ("truncated body", Frames.Raw([0x00, 0x53, 0x11, 0xc0, 0x20, 0x04]), "amqp:decode-error"),
        () => ("performative without a session", Frames.Flow(), "amqp:connection:framing-error"),
        () => ("end without a session", Frames.End(), "amqp:connection:framing-error"),
    ];

    [Test]
    [MethodDataSource(nameof(InvalidFrames))]
    public async Task Closes_the_connection_for_an_invalid_frame(string name, byte[] frame, string condition)
    {
        var connection = await TestConnection.OpenAsync();

        await connection.SendAsync(frame);

        var close = await connection.Received.ReadAsync(AmqpDescriptor.Close);
        await Assert.That(close.Condition).IsEqualTo(condition).Because(name);
        await Assert.That(close.Description).IsNotNull();
        await connection.SendAsync(Frames.Close());
        await connection.WaitForCompletionAsync();
    }

    [Test]
    public async Task Skips_an_extended_header_and_ignores_empty_frames_on_any_channel()
    {
        var connection = await TestConnection.OpenAsync();
        var begin = Frames.Begin(channel: 3);

        await connection.SendAsync(
            Frames.Heartbeat, Frames.Raw([], channel: 9000), Frames.Raw([1, 2, 3, 4], dataOffset: 3), Frames.Raw([9, 9, 9, 9, .. begin[8..]], channel: 3, dataOffset: 3));

        await Assert.That((await connection.Received.ReadAsync(AmqpDescriptor.Begin)).Channel).IsEqualTo((ushort)3);
    }

    // Same scenario as ConnectionIdleTimeoutRemoteTest in AMQPNetLite/ProtocolTests.cs#L380 and idleLine in
    // Qpid/connection/IdleTimeoutTest.java#L71.
    [Test]
    public async Task Sends_an_empty_frame_when_it_sent_nothing_for_half_of_the_clients_timeout()
    {
        var connection = await TestConnection.OpenAsync(open: Frames.Open(idleTimeOut: 30_000));

        for (var i = 0; i < 3; i++)
        {
            connection.Clock.Advance(TimeSpan.FromSeconds(15));
            var heartbeat = await connection.Received.ReadAsync();
            await Assert.That(heartbeat.Size).IsEqualTo(8);
            await Assert.That(heartbeat.Channel).IsEqualTo((ushort)0);
        }

        // Another frame postpones the next one.
        connection.Clock.Advance(TimeSpan.FromSeconds(10));
        await connection.SendAsync(Frames.Begin());
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        connection.Clock.Advance(TimeSpan.FromSeconds(10));
        await connection.SendAsync(Frames.End());
        await connection.Received.ReadAsync(AmqpDescriptor.End);
        connection.Clock.Advance(TimeSpan.FromSeconds(15));
        await Assert.That((await connection.Received.ReadAsync()).Size).IsEqualTo(8);
    }

    [Test]
    public async Task Accepts_the_shortest_timeout_of_a_client()
    {
        var connection = await TestConnection.OpenAsync(open: Frames.Open(idleTimeOut: 5_000));

        connection.Clock.Advance(TimeSpan.FromMilliseconds(2_500));

        await Assert.That((await connection.Received.ReadAsync()).Size).IsEqualTo(8);
    }

    [Test]
    [Arguments(null)]
    [Arguments(0u)]
    public async Task Sends_no_empty_frames_to_a_client_without_a_timeout(uint? idleTimeOut)
    {
        var connection = await TestConnection.OpenAsync(open: Frames.Open(idleTimeOut: idleTimeOut));

        connection.Clock.Advance(TimeSpan.FromSeconds(239));
        await connection.SendAsync(Frames.Begin());

        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
    }

    // Same scenario as ConnectionIdleTimeoutLocalTest in AMQPNetLite/ProtocolTests.cs#L429.
    [Test]
    public async Task Closes_the_connection_when_the_client_was_silent_for_twice_our_timeout()
    {
        var connection = await TestConnection.BeginAsync();

        connection.Clock.Advance(TimeSpan.FromSeconds(239));
        await connection.SendAsync(Frames.Heartbeat);
        await connection.SynchronizeAsync();
        connection.Clock.Advance(TimeSpan.FromSeconds(239));
        await connection.SynchronizeAsync();
        connection.Clock.Advance(TimeSpan.FromSeconds(240));

        await connection.ExpectCloseAsync("amqp:connection:forced");
        await Assert.That(connection.Completion.IsCompleted).IsFalse();
        connection.Clock.Advance(TimeSpan.FromSeconds(1));
        await connection.WaitForCompletionAsync();
    }

    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    public async Task Closes_the_transport_when_the_client_does_not_open_in_time(int steps)
    {
        var connection = new TestConnection();
        byte[][] parts = [Frames.SaslHeader, Frames.SaslInit("ANONYMOUS")];
        await connection.SendAsync([.. parts.Take(steps)]);
        if (steps > 0)
        {
            await connection.Received.ReadBytesAsync(8);
            await connection.Received.ReadAsync(AmqpDescriptor.SaslMechanisms);
        }

        if (steps > 1)
        {
            await connection.Received.ReadAsync(AmqpDescriptor.SaslOutcome);
        }

        connection.Clock.Advance(TimeSpan.FromSeconds(240));

        await Assert.That(await connection.Received.ReadToEndAsync()).IsEqualTo(0);
        await connection.WaitForCompletionAsync();
    }

    [Test]
    public async Task Answers_a_close_without_an_error_and_ends_every_link_once()
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session));
        await connection.SendAsync(Frames.Attach(0), Frames.Attach(1), Frames.Close());

        var close = await connection.Received.ReadAsync(AmqpDescriptor.Close);

        await Assert.That(close.Condition).IsNull();
        await Assert.That(await connection.Received.ReadToEndAsync()).IsEqualTo(0);
        await connection.WaitForCompletionAsync();
        await Assert.That(string.Join(' ', handler!.Links.Select(link => link.EndCalls))).IsEqualTo("1 1");
    }

    // Part 2, section 2.4.3: "A close frame MAY be received on any channel up to the maximum channel number".
    [Test]
    public async Task Answers_a_close_on_another_channel()
    {
        var connection = await TestConnection.OpenAsync();

        await connection.SendAsync(Frames.Close(channel: 5));

        await Assert.That((await connection.Received.ReadAsync(AmqpDescriptor.Close)).Condition).IsNull();
        await connection.WaitForCompletionAsync();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Ends_every_link_once_when_the_client_disconnects(bool withError)
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session));
        await connection.SendAsync(Frames.Attach(0), Frames.Attach(1), Frames.Detach(0));
        await connection.SynchronizeAsync();

        // The first bytes of a frame that never completes.
        await connection.SendAsync([0, 0, 0]);
        connection.Disconnect(withError ? new IOException("reset") : null);

        await connection.WaitForCompletionAsync();
        await Assert.That(string.Join(' ', handler!.Links.SelectMany(link => link.Calls))).IsEqualTo("detach ended");
    }

    [Test]
    public async Task Ends_when_the_client_stops_reading()
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session));
        connection.StopReading();

        await connection.SendAsync(Frames.Attach(0), Frames.Flow(echo: true));

        await connection.WaitForCompletionAsync();
        await Assert.That(handler!.Links.Single().EndCalls).IsEqualTo(1);
    }

    [Test]
    public async Task Waits_one_second_for_the_answer_to_an_error()
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session));
        await connection.SendAsync(Frames.Attach(0), Frames.Open());

        await connection.ExpectCloseAsync("amqp:illegal-state");

        // Frames that crossed our close frame are ignored.
        await connection.SendAsync(Frames.Attach(1), Frames.Flow(echo: true), Frames.Raw([0x40]));
        connection.Clock.Advance(TimeSpan.FromMilliseconds(999));
        await Assert.That(connection.Completion.IsCompleted).IsFalse();
        connection.Clock.Advance(TimeSpan.FromMilliseconds(1));

        await connection.WaitForCompletionAsync();
        await Assert.That(await connection.Received.ReadToEndAsync()).IsEqualTo(0);
        await Assert.That(handler!.Links.Single().EndCalls).IsEqualTo(1);
    }

    [Test]
    public async Task Shutdown_closes_the_connection_and_does_not_wait_for_ever()
    {
        RecordingHandler? handler = null;
        var connection = await TestConnection.BeginAsync(session => handler = new RecordingHandler(session));
        await connection.SendAsync(Frames.Attach(0));
        await connection.SynchronizeAsync();

        await connection.ShutDownAsync();

        await connection.ExpectCloseAsync("amqp:connection:forced");
        connection.Clock.Advance(TimeSpan.FromSeconds(1));
        await connection.WaitForCompletionAsync();
        await Assert.That(handler!.Links.Single().EndCalls).IsEqualTo(1);
    }

    [Test]
    public async Task Shutdown_ends_as_soon_as_the_client_answers()
    {
        var connection = await TestConnection.OpenAsync();

        await connection.ShutDownAsync();
        await connection.ExpectCloseAsync("amqp:connection:forced");
        await connection.SendAsync(Frames.Close());

        await connection.WaitForCompletionAsync();
    }

    [Test]
    public async Task Shutdown_before_the_protocol_header_closes_the_transport()
    {
        var connection = new TestConnection();

        await connection.ShutDownAsync();

        await connection.WaitForCompletionAsync();
        await Assert.That(await connection.Received.ReadToEndAsync()).IsEqualTo(0);
    }

    [Test]
    public async Task Shutdown_does_not_wait_for_a_client_that_does_not_read()
    {
        // The transport holds only a few bytes, so the writer waits until the client reads.
        var connection = await TestConnection.BeginAsync(pipeOptions: new(pauseWriterThreshold: 32, resumeWriterThreshold: 16));
        await connection.SendAsync(Frames.Begin(channel: 1));
        await connection.SendAsync(Frames.Begin(channel: 2));

        await connection.ShutDownAsync();

        await Eventually.AdvanceUntilAsync(connection.Clock, () => connection.Completion.IsCompleted);
        await connection.WaitForCompletionAsync();
    }

    [Test]
    public async Task Stops_reading_from_a_client_that_does_not_read_the_answers()
    {
        var connection = await TestConnection.BeginAsync();
        var requests = Enumerable.Repeat(Frames.Flow(echo: true), 1000).ToArray();
        var sent = 0;

        // Without a limit, this never ends: every request adds an answer to the outbox.
        var sending = Task.Run(async () =>
        {
            while (sent < 100)
            {
                await connection.SendAsync(requests);
                Interlocked.Increment(ref sent);
            }
        });
        await Eventually.StopsChangingAsync(() => Volatile.Read(ref sent));

        await Assert.That(Volatile.Read(ref sent)).IsLessThan(100);

        // Reading makes the server continue, and nothing was lost.
        for (var i = 0; i < 100_000; i++)
        {
            await connection.Received.ReadAsync(AmqpDescriptor.Flow);
        }

        await sending;
    }

    [Test]
    public async Task A_failing_handler_closes_only_its_connection_and_does_not_fail_the_task()
    {
        var connection = await TestConnection.BeginAsync(session => new RecordingHandler(session)
        {
            Attached = link =>
            {
                link.Ended = () => throw new InvalidOperationException("ended");
                if (link.Handle == 2)
                {
                    throw new InvalidOperationException("attach");
                }
            },
        });

        await connection.SendAsync(Frames.Attach(0), Frames.Attach(1), Frames.Attach(2));

        await connection.ExpectCloseAsync("amqp:internal-error");
        await connection.SendAsync(Frames.Close());
        await connection.WaitForCompletionAsync();
    }

    private static string DescribeOpen(ReceivedFrame frame)
    {
        var open = AmqpOpen.Decode(frame.Body);
        AmqpMapReader.TryFind(open.Properties, "product"u8, out var product);
        AmqpMapReader.TryFind(open.Properties, "version"u8, out var version);
        return $"{open.ContainerId.Length} {open.Hostname.HasValue} {open.MaxFrameSize} {open.ChannelMax} {open.IdleTimeOut}"
            + $" product={new AmqpReader(product).ReadString()} version={new AmqpReader(version).ReadString()}";
    }
}

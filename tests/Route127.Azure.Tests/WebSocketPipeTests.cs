using System.Buffers;
using System.Buffers.Binary;
using System.IO.Pipelines;
using System.Net.WebSockets;
using Microsoft.AspNetCore.Connections;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp.ProtocolTests;
using Route127.Amqp.Server;
using Route127.Testing;
using Route127.Tests.Shared;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Tests;

// The rules are under "Data" and "WebSocket adapter" in issue #37.
public class WebSocketPipeTests
{
    // Only stops a broken test from hanging. No assertion depends on its length.
    private static TimeSpan HangLimit => TestWait.Limit;

    private static readonly TimeSpan CloseLimit = TimeSpan.FromSeconds(2);

    [Test]
    public async Task A_frame_spread_over_many_messages_arrives_whole()
    {
        await using var connection = new TestConnection();
        var frame = CreateBytes(300);

        foreach (var value in frame)
        {
            await connection.SendAsync([value]);
        }

        await AssertReceivedAsync(connection, frame);
    }

    [Test]
    public async Task Many_frames_in_one_message_arrive_in_order()
    {
        await using var connection = new TestConnection();
        var frames = CreateBytes(100_000);

        var sending = connection.SendAsync(frames);

        await AssertReceivedAsync(connection, frames);
        await sending.WaitAsync(HangLimit);
    }

    [Test]
    public async Task A_message_in_several_websocket_frames_arrives_whole()
    {
        await using var connection = new TestConnection();
        var bytes = CreateBytes(30);

        await connection.Client.SendAsync(bytes.AsMemory(0, 10), WebSocketMessageType.Binary, endOfMessage: false, CancellationToken.None);
        await connection.Client.SendAsync(bytes.AsMemory(10, 10), WebSocketMessageType.Binary, endOfMessage: false, CancellationToken.None);
        await connection.Client.SendAsync(bytes.AsMemory(20, 10), WebSocketMessageType.Binary, endOfMessage: true, CancellationToken.None);

        await AssertReceivedAsync(connection, bytes);
    }

    [Test]
    public async Task Empty_messages_mean_nothing()
    {
        await using var connection = new TestConnection();

        await connection.SendAsync([]);
        await connection.SendAsync([1]);
        await connection.SendAsync([]);
        await connection.SendAsync([]);
        await connection.SendAsync([2]);

        await AssertReceivedAsync(connection, [1, 2]);
    }

    // The largest size is more than the engine writes in one flush, and more than one buffer of the pipe.
    [Test]
    [Arguments(1)]
    [Arguments(125)]
    [Arguments(4096)]
    [Arguments(4097)]
    [Arguments(200_000)]
    public async Task Each_flush_is_one_binary_message(int length)
    {
        await using var connection = new TestConnection();
        var first = CreateBytes(length);

        var flushes = Task.Run(async () =>
        {
            // In small pieces, as the engine writes headers and payloads.
            foreach (var piece in first.Chunk(1000))
            {
                connection.Pipe.Output.Write(piece);
            }

            await connection.Pipe.Output.FlushAsync();
            await connection.Pipe.Output.WriteAsync(new byte[] { 42 });
        });

        await AssertMessageAsync(connection, first);
        await AssertMessageAsync(connection, [42]);
        await flushes.WaitAsync(HangLimit);
    }

    // The Java client ignores the data of continuation frames, so FIN must be set on the first and only frame.
    [Test]
    [Arguments(100)]
    [Arguments(50_000)]
    [Arguments(200_000)]
    public async Task A_message_has_a_single_websocket_frame(int length)
    {
        var (client, server) = InMemoryStream.CreatePair(toServerLimit: 0, toClientLimit: 0);
        await using var pipe = new WebSocketPipe(CreateServer(server), new FakeTimeProvider());
        await using var lostAtTheEnd = client;

        await pipe.Output.WriteAsync(CreateBytes(length)).AsTask().WaitAsync(HangLimit);

        var header = new byte[10];
        await client.ReadExactlyAsync(header).AsTask().WaitAsync(HangLimit);
        var announced = header[1] switch
        {
            126 => BinaryPrimitives.ReadUInt16BigEndian(header.AsSpan(2)),
            127 => BinaryPrimitives.ReadInt64BigEndian(header.AsSpan(2)),
            var small => small,
        };

        // FIN and the opcode for binary.
        await Assert.That((int)header[0]).IsEqualTo(0x82);
        await Assert.That(announced).IsEqualTo(length);
    }

    [Test]
    public async Task A_flush_without_data_sends_nothing()
    {
        await using var connection = new TestConnection();

        await connection.Pipe.Output.FlushAsync();
        await connection.Pipe.Output.WriteAsync(new byte[] { 1 });

        await AssertMessageAsync(connection, [1]);
    }

    // The engine wakes its read loop this way, also when it is idle.
    [Test]
    public async Task Waking_the_reader_keeps_the_connection()
    {
        await using var connection = new TestConnection();

        for (var i = 0; i < 3; i++)
        {
            var read = connection.Pipe.Input.ReadAsync();
            connection.Pipe.Input.CancelPendingRead();
            var result = await read.AsTask().WaitAsync(HangLimit);
            await Assert.That(result.IsCanceled).IsTrue();
            connection.Pipe.Input.AdvanceTo(result.Buffer.Start);
        }

        await connection.SendAsync([1, 2, 3]);
        await AssertReceivedAsync(connection, [1, 2, 3]);
        await connection.Pipe.Output.WriteAsync(new byte[] { 4 });
        await AssertMessageAsync(connection, [4]);
    }

    [Test]
    public async Task A_text_message_ends_the_connection_with_1003()
    {
        await using var connection = new TestConnection();

        await connection.SendAsync([1]);
        await connection.Client.SendAsync("text"u8.ToArray(), WebSocketMessageType.Text, endOfMessage: true, CancellationToken.None);

        // What came before the text still arrives.
        await Assert.That(await ReadToEndAsync(connection.Pipe.Input)).IsEquivalentTo(new byte[] { 1 });
        var disposing = connection.Pipe.DisposeAsync();
        await AssertClosedAsync(connection, WebSocketCloseStatus.InvalidMessageType);
        await connection.Client.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None);
        await disposing.AsTask().WaitAsync(HangLimit);
    }

    [Test]
    public async Task Closes_with_1000_when_the_engine_has_ended()
    {
        await using var connection = new TestConnection();
        await connection.Pipe.Output.WriteAsync(new byte[] { 1 });

        var disposing = connection.Pipe.DisposeAsync().AsTask();

        await AssertMessageAsync(connection, [1]);
        await AssertClosedAsync(connection, WebSocketCloseStatus.NormalClosure);

        // Data that the client sent before it saw the close is ignored.
        await connection.SendAsync([1, 2, 3]);
        await connection.Client.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None);
        await disposing.WaitAsync(HangLimit);
    }

    [Test]
    public async Task Answers_a_client_that_closes_first()
    {
        await using var connection = new TestConnection();
        await connection.SendAsync([1, 2]);
        await connection.Client.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None);

        await Assert.That(await ReadToEndAsync(connection.Pipe.Input)).IsEquivalentTo(new byte[] { 1, 2 });
        await connection.Pipe.DisposeAsync().AsTask().WaitAsync(HangLimit);

        await AssertClosedAsync(connection, WebSocketCloseStatus.NormalClosure);
    }

    // A close frame without a payload.
    [Test]
    public async Task Answers_a_close_without_a_status()
    {
        var (client, server) = InMemoryStream.CreatePair(toServerLimit: 0, toClientLimit: 0);
        await using var pipe = new WebSocketPipe(CreateServer(server), new FakeTimeProvider());
        await using var lostAtTheEnd = client;

        // FIN and close, masked, with a length of zero and an empty mask.
        await client.WriteAsync(new byte[] { 0x88, 0x80, 0, 0, 0, 0 });

        await Assert.That(await ReadToEndAsync(pipe.Input)).IsEmpty();
        await pipe.DisposeAsync().AsTask().WaitAsync(HangLimit);
        var answer = new byte[4];
        await client.ReadExactlyAsync(answer).AsTask().WaitAsync(HangLimit);
        await Assert.That(answer).IsEquivalentTo(new byte[] { 0x88, 2, 0x03, 0xE8 });
    }

    // How the .NET Service Bus client closes:
    // https://github.com/Azure/azure-amqp/blob/a09e9eb5b166245a9fe11e64cb5f3f0d8657d835/src/Transport/WebSocketTransport.cs#L150
    [Test]
    public async Task The_close_of_the_dotnet_client_is_not_a_lost_connection()
    {
        await using var connection = new TestConnection();
        await connection.SendAsync([1, 2]);

        var closing = connection.Client.CloseAsync(WebSocketCloseStatus.Empty, string.Empty, CancellationToken.None);

        await Assert.That(await ReadToEndAsync(connection.Pipe.Input)).IsEquivalentTo(new byte[] { 1, 2 });
        await connection.Pipe.DisposeAsync().AsTask().WaitAsync(HangLimit);
        await closing.WaitAsync(HangLimit);
    }

    [Test]
    public async Task Both_sides_can_close_at_once()
    {
        await using var connection = new TestConnection();

        var disposing = connection.Pipe.DisposeAsync().AsTask();
        await connection.Client.CloseAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None).WaitAsync(HangLimit);

        await disposing.WaitAsync(HangLimit);
        await Assert.That(connection.Client.CloseStatus).IsEqualTo(WebSocketCloseStatus.NormalClosure);
    }

    [Test]
    public async Task Stops_waiting_for_the_answer_to_a_close_after_2_seconds()
    {
        await using var connection = new TestConnection();

        var disposing = connection.Pipe.DisposeAsync().AsTask();
        await AssertClosedAsync(connection, WebSocketCloseStatus.NormalClosure);

        // The timer runs inside Advance, so an earlier limit would have aborted the WebSocket here.
        connection.Time.Advance(CloseLimit - TimeSpan.FromTicks(1));
        await Assert.That(connection.Server.State).IsEqualTo(WebSocketState.CloseSent);

        connection.Time.Advance(TimeSpan.FromTicks(1));
        await disposing.WaitAsync(HangLimit);
    }

    [Test]
    public async Task Stops_after_2_seconds_when_the_client_does_not_read()
    {
        await using var connection = new TestConnection(toClientLimit: 1000);

        // As the engine does when it gives up on a client.
        var flush = connection.Pipe.Output.WriteAsync(CreateBytes(5000));
        await Assert.That(flush.IsCompleted).IsFalse();
        connection.Pipe.Output.CancelPendingFlush();
        await Assert.That((await flush.AsTask().WaitAsync(HangLimit)).IsCanceled).IsTrue();

        var disposing = connection.Pipe.DisposeAsync().AsTask();
        await Assert.That(disposing.IsCompleted).IsFalse();
        connection.Time.Advance(CloseLimit);
        await disposing.WaitAsync(HangLimit);
    }

    [Test]
    public async Task A_connection_lost_during_a_read_ends_the_reader_like_tcp()
    {
        await using var connection = new TestConnection();
        var read = connection.Pipe.Input.ReadAsync().AsTask();

        connection.Client.Abort();

        await Assert.That(async () => await read.WaitAsync(HangLimit)).Throws<ConnectionResetException>();
        await connection.Pipe.DisposeAsync().AsTask().WaitAsync(HangLimit);
    }

    [Test]
    public async Task A_connection_lost_during_a_write_ends_both_directions()
    {
        await using var connection = new TestConnection(toClientLimit: 1000);
        var flush = connection.Pipe.Output.WriteAsync(CreateBytes(5000)).AsTask();
        await Assert.That(flush.IsCompleted).IsFalse();

        connection.Client.Abort();

        await Assert.That((await flush.WaitAsync(HangLimit)).IsCompleted).IsTrue();
        await Assert.That(async () => await connection.Pipe.Input.ReadAsync().AsTask().WaitAsync(HangLimit)).Throws<ConnectionResetException>();
        await connection.Pipe.DisposeAsync().AsTask().WaitAsync(HangLimit);
    }

    // Without data from the client, only the failed write shows that it is gone.
    [Test]
    public async Task A_failed_write_also_ends_the_reader()
    {
        var (client, server) = InMemoryStream.CreatePair(toServerLimit: 0, toClientLimit: 0);
        await using var pipe = new WebSocketPipe(CreateServer(server), new FakeTimeProvider());
        await using var lostAtTheEnd = client;
        var read = pipe.Input.ReadAsync().AsTask();
        client.RefuseWrites();

        var flush = await pipe.Output.WriteAsync(new byte[] { 1 }).AsTask().WaitAsync(HangLimit);

        await Assert.That(flush.IsCompleted).IsTrue();
        await Assert.That(async () => await read.WaitAsync(HangLimit)).Throws<ConnectionResetException>();
    }

    [Test]
    public async Task Invalid_websocket_data_gets_1002_and_ends_the_reader()
    {
        var (client, server) = InMemoryStream.CreatePair(toServerLimit: 0, toClientLimit: 0);
        await using var pipe = new WebSocketPipe(CreateServer(server), new FakeTimeProvider());
        await using var lostAtTheEnd = client;

        // A binary frame without a mask, which a client must not send.
        await client.WriteAsync(new byte[] { 0x82, 1, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0 });

        await Assert.That(async () => await pipe.Input.ReadAsync().AsTask().WaitAsync(HangLimit)).Throws<ConnectionResetException>();
        var answer = new byte[4];
        await client.ReadExactlyAsync(answer).AsTask().WaitAsync(HangLimit);
        await Assert.That(answer).IsEquivalentTo(new byte[] { 0x88, 2, 0x03, 0xEA });
    }

    [Test]
    public async Task A_reader_that_does_not_read_stops_the_client()
    {
        const int total = 1_000_000;
        var (clientStream, serverStream) = InMemoryStream.CreatePair(toServerLimit: 0, toClientLimit: 0);
        using var client = WebSocket.CreateFromStream(clientStream, new WebSocketCreationOptions { IsServer = false });
        var bytes = CreateBytes(total);
        await client.SendAsync(bytes, WebSocketMessageType.Binary, endOfMessage: true, CancellationToken.None);

        // Everything is there already, so the adapter receives on this thread until it must wait for the reader.
        await using var pipe = new WebSocketPipe(CreateServer(serverStream), new FakeTimeProvider());
        await using var lostAtTheEnd = clientStream;

        // 64 KB, one buffer of 4 KB and what the WebSocket itself reads ahead.
        await Assert.That(serverStream.BytesRead).IsBetween(64 * 1024, 80 * 1024);

        await Assert.That(await ReadAsync(pipe.Input, total)).IsEquivalentTo(bytes, CollectionOrdering.Matching);
    }

    // The engine collects a whole frame before it uses it, and a frame can be larger than the limit.
    [Test]
    public async Task A_reader_that_waits_for_more_than_the_limit_gets_it()
    {
        await using var connection = new TestConnection();
        var frame = CreateBytes(262_144);

        var sending = connection.SendAsync(frame);
        var result = await connection.Pipe.Input.ReadAtLeastAsync(frame.Length).AsTask().WaitAsync(HangLimit);

        await Assert.That(result.Buffer.Length).IsEqualTo(frame.Length);
        connection.Pipe.Input.AdvanceTo(result.Buffer.End);
        await sending.WaitAsync(HangLimit);
    }

    [Test]
    public async Task Disposing_with_unread_data_ends()
    {
        await using var connection = new TestConnection();
        var sending = connection.SendAsync(CreateBytes(1_000_000));

        var disposing = connection.Pipe.DisposeAsync().AsTask();
        await AssertClosedAsync(connection, WebSocketCloseStatus.NormalClosure);
        await sending.WaitAsync(HangLimit);
        await connection.Client.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None);

        await disposing.WaitAsync(HangLimit);
    }

    // The engine has more tests of this, with a pipe instead of a WebSocket.
    [Test]
    public async Task Connection_goes_on_when_the_pipe_has_lost_the_read_loop()
    {
        var scheduler = new FailingPipeScheduler();
        var clock = new FakeTimeProvider();
        var (clientStream, serverStream) = InMemoryStream.CreatePair(toServerLimit: 4096, toClientLimit: 64 * 1024);
        var client = WebSocket.CreateFromStream(clientStream, new WebSocketCreationOptions { IsServer = false, KeepAliveInterval = TimeSpan.Zero });
        await using var clientPipe = new WebSocketPipe(client, TimeProvider.System);
        await using var pipe = new WebSocketPipe(CreateServer(serverStream), TimeProvider.System, scheduler);
        var engine = new AmqpConnectionHost(
            new AmqpServerIdentity("Test", "1.2.3"),
            FakeLinkEndpointResolver.Refusing(new AmqpErrorInfo("amqp:not-found", "No links.")),
            new FakeMemoryBudget(),
            clock,
            NullLogger<AmqpConnectionHost>.Instance);
        var running = engine.RunAsync(pipe, new ConnectionInfo("c1", null, IsTls: false, IsWebSocket: true), CancellationToken.None);
        var protocol = new ProtocolClient(clientPipe);
        await protocol.OpenAsync(Frames.Open(idleTimeOut: 30_000));

        // As the engine wakes its read loop. The wake can get lost only while the read loop waits.
        scheduler.FailNext();
        while (scheduler.Failures == 0)
        {
            try
            {
                pipe.Input.CancelPendingRead();
                await Task.Yield();
            }
            catch (OutOfMemoryException)
            {
            }
        }

        // The timer rings for the heartbeat, and finds the read loop.
        clock.Advance(TimeSpan.FromSeconds(15));
        await protocol.SendAsync(Frames.Begin());
        await protocol.ExpectAsync<Begin>();

        await protocol.SendAsync(Frames.Close());
        await protocol.ExpectAsync<Close>();
        await running.WaitAsync(HangLimit);
    }

    // The pipe waits with more data until the engine has read. It must not wait for ever when that could not be queued.
    [Test]
    public async Task Work_runs_at_once_when_the_pool_has_no_memory()
    {
        var hasMemory = false;
        var scheduler = new InlineFallbackScheduler((action, state) =>
        {
            if (!hasMemory)
            {
                throw new OutOfMemoryException();
            }

            ThreadPool.UnsafeQueueUserWorkItem(action, state, preferLocal: false);
        });
        var pipe = new Pipe(new PipeOptions(writerScheduler: scheduler, pauseWriterThreshold: 1, resumeWriterThreshold: 1));

        foreach (var value in (bool[])[false, true])
        {
            hasMemory = value;
            var write = pipe.Writer.WriteAsync(new byte[] { 1 }).AsTask();
            await Assert.That(write.IsCompleted).IsFalse();
            pipe.Reader.AdvanceTo((await pipe.Reader.ReadAsync()).Buffer.End);
            await write.WaitAsync(HangLimit);
        }
    }

    private static byte[] CreateBytes(int length)
    {
        var bytes = new byte[length];
        new Random(length).NextBytes(bytes);
        return bytes;
    }

    private static WebSocket CreateServer(Stream stream) =>
        WebSocket.CreateFromStream(stream, new WebSocketCreationOptions { IsServer = true, KeepAliveInterval = TimeSpan.Zero });

    private static async Task<byte[]> ReadAsync(PipeReader reader, int length)
    {
        var received = new ArrayBufferWriter<byte>();
        while (received.WrittenCount < length)
        {
            var result = await reader.ReadAsync().AsTask().WaitAsync(HangLimit);
            foreach (var segment in result.Buffer)
            {
                received.Write(segment.Span);
            }

            reader.AdvanceTo(result.Buffer.End);
            if (result.IsCompleted)
            {
                break;
            }
        }

        return received.WrittenSpan.ToArray();
    }

    private static Task<byte[]> ReadToEndAsync(PipeReader reader) => ReadAsync(reader, int.MaxValue);

    private static async Task AssertReceivedAsync(TestConnection connection, byte[] expected) =>
        await Assert.That(await ReadAsync(connection.Pipe.Input, expected.Length)).IsEquivalentTo(expected, CollectionOrdering.Matching);

    private static async Task AssertMessageAsync(TestConnection connection, byte[] expected)
    {
        // One byte more, so that a longer message is noticed.
        var buffer = new byte[expected.Length + 1];
        var count = 0;
        ValueWebSocketReceiveResult result;
        do
        {
            result = await connection.Client.ReceiveAsync(buffer.AsMemory(count), CancellationToken.None).AsTask().WaitAsync(HangLimit);
            count += result.Count;
        }
        while (!result.EndOfMessage && count < buffer.Length);

        await Assert.That(result.MessageType).IsEqualTo(WebSocketMessageType.Binary);
        await Assert.That(result.EndOfMessage).IsTrue();
        await Assert.That(buffer[..count]).IsEquivalentTo(expected, CollectionOrdering.Matching);
    }

    private static async Task AssertClosedAsync(TestConnection connection, WebSocketCloseStatus status)
    {
        var result = await connection.Client.ReceiveAsync(new byte[1].AsMemory(), CancellationToken.None).AsTask().WaitAsync(HangLimit);

        await Assert.That(result.MessageType).IsEqualTo(WebSocketMessageType.Close);
        await Assert.That(connection.Client.CloseStatus).IsEqualTo(status);
    }

    private sealed class TestConnection : IAsyncDisposable
    {
        public TestConnection(long toClientLimit = 64 * 1024)
        {
            var (client, server) = InMemoryStream.CreatePair(toServerLimit: 4096, toClientLimit);
            Client = WebSocket.CreateFromStream(client, new WebSocketCreationOptions { IsServer = false, KeepAliveInterval = TimeSpan.Zero });
            Server = CreateServer(server);
            Pipe = new WebSocketPipe(Server, Time);
        }

        public FakeTimeProvider Time { get; } = new();

        public WebSocket Client { get; }

        public WebSocket Server { get; }

        public WebSocketPipe Pipe { get; }

        public Task SendAsync(byte[] bytes) =>
            Client.SendAsync(bytes, WebSocketMessageType.Binary, endOfMessage: true, CancellationToken.None);

        public async ValueTask DisposeAsync()
        {
            // Ends the connection, so that the pipe does not wait for an answer to its close.
            Client.Abort();
            await Pipe.DisposeAsync().AsTask().WaitAsync(HangLimit);
        }
    }
}

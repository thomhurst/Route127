using System.Buffers;
using System.Collections.Concurrent;
using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Tests.Shared;
using TUnit.Assertions.Enums;

namespace Route127.Azure.Tests;

public class ProtocolDetectionTests
{
    // Only stops a broken test from hanging. No assertion depends on its length.
    private static TimeSpan HangLimit => TestWait.Limit;

    private static readonly TimeSpan TimeLimit = TimeSpan.FromSeconds(10);

    private static readonly byte[] AmqpHeader = [.. "AMQP"u8, 0, 1, 0, 0];

    // The detection table in issue #37. The first column is Latin-1 text, so that each character is one byte.
    public static IEnumerable<Func<(string Sent, string Handler)>> DetectionTable()
    {
        (string, string)[] rows =
        [
            ("AMQP", "amqp"),
            ("AMQP\0\u0001\0\0", "amqp"),
            ("AMQP\u0003\u0001\0\0\0\0\0\u0010", "amqp"),
            ("G", "http"),
            ("GET / HTTP/1.1\r\n\r\n", "http"),
            ("Z", "http"),
            ("ACL / HTTP/1.1\r\n\r\n", "http"),
            ("AMQ / HTTP/1.1\r\n\r\n", "http"),
            ("AMqP", "http"),
            ("\u0016\u0003\u0001\u0002", "closed"),
            ("\0", "closed"),
            ("amqp", "closed"),
            ("get / HTTP/1.1\r\n\r\n", "closed"),
            ("@", "closed"),
            ("[", "closed"),
            ("\u00FF", "closed"),
        ];

        return rows.Select(row => (Func<(string, string)>)(() => row));
    }

    [Test]
    [MethodDataSource(nameof(DetectionTable))]
    public async Task Bytes_in_one_piece_reach_the_right_handler(string sent, string handler)
    {
        var bytes = Encoding.Latin1.GetBytes(sent);
        await using var connection = new TestConnection();

        await connection.SendAsync(bytes);

        await AssertHandledAsync(connection, handler, bytes);
    }

    [Test]
    [MethodDataSource(nameof(DetectionTable))]
    public async Task Bytes_sent_one_at_a_time_reach_the_right_handler(string sent, string handler)
    {
        var bytes = Encoding.Latin1.GetBytes(sent);
        await using var connection = new TestConnection();

        foreach (var value in bytes)
        {
            await connection.SendAsync([value]);
        }

        await AssertHandledAsync(connection, handler, bytes);
    }

    [Test]
    [Arguments("A", "C", "http")]
    [Arguments("AM", "X", "http")]
    [Arguments("AMQ", "P", "amqp")]
    [Arguments("AMQ", " ", "http")]
    public async Task Decides_on_the_first_byte_that_allows_it(string undecided, string deciding, string handler)
    {
        await using var connection = new TestConnection();

        await connection.SendAsync(Encoding.Latin1.GetBytes(undecided));
        await Assert.That(connection.Handler).IsNull();
        await Assert.That(connection.Closed.IsCompleted).IsFalse();

        await connection.SendAsync(Encoding.Latin1.GetBytes(deciding));
        await AssertHandledAsync(connection, handler, Encoding.Latin1.GetBytes(undecided + deciding));
    }

    // Kestrel's TLS middleware gives the next middleware a reader over a stream instead of a pipe.
    [Test]
    [Arguments("AMQP\0\u0001\0\0", "amqp")]
    [Arguments("ACL / HTTP/1.1\r\n\r\n", "http")]
    public async Task Works_with_a_reader_over_a_stream(string sent, string handler)
    {
        var bytes = Encoding.Latin1.GetBytes(sent);
        await using var connection = new TestConnection(readFromStream: true);

        foreach (var value in bytes)
        {
            await connection.SendAsync([value]);
        }

        await AssertHandledAsync(connection, handler, bytes);
    }

    [Test]
    public async Task Tls_client_is_named_in_one_warning()
    {
        await using var connection = new TestConnection();

        await connection.SendAsync([0x16, 0x03, 0x01]);
        await connection.Closed.WaitAsync(HangLimit);

        var entry = await Assert.That(connection.LogEntries).HasSingleItem();
        await Assert.That(entry).StartsWith("Warning Route127.Azure.ProtocolDetection ");
        await Assert.That(entry).Contains("TLS handshake");
    }

    [Test]
    public async Task Unknown_first_byte_is_named_in_one_warning()
    {
        await using var connection = new TestConnection();

        await connection.SendAsync([0x0A]);
        await connection.Closed.WaitAsync(HangLimit);

        var entry = await Assert.That(connection.LogEntries).HasSingleItem();
        await Assert.That(entry).StartsWith("Warning Route127.Azure.ProtocolDetection ");
        await Assert.That(entry).Contains("0x0A");
    }

    [Test]
    [Arguments("")]
    [Arguments("A")]
    [Arguments("AMQ")]
    public async Task Connection_is_closed_10_seconds_after_it_opened(string sent)
    {
        await using var connection = new TestConnection();

        // The bytes arrive late, so this also shows that they do not restart the limit.
        connection.Time.Advance(TimeLimit - TimeSpan.FromMilliseconds(1));
        await connection.SendAsync(Encoding.Latin1.GetBytes(sent));
        await Assert.That(connection.Closed.IsCompleted).IsFalse();

        connection.Time.Advance(TimeSpan.FromMilliseconds(1));
        await connection.Closed.WaitAsync(HangLimit);

        await Assert.That(connection.Handler).IsNull();
    }

    [Test]
    public async Task Time_limit_ends_with_the_detection()
    {
        await using var connection = new TestConnection();
        await connection.SendAsync(AmqpHeader);
        await Assert.That(connection.Handler).IsEqualTo("amqp");
        await connection.ReceiveAsync(AmqpHeader.Length);

        var nextByte = connection.ReceiveAsync(1);
        connection.Time.Advance(TimeLimit * 2);
        await Assert.That(nextByte.IsCompleted).IsFalse();

        await connection.SendAsync([42]);
        await Assert.That(await nextByte).IsEquivalentTo(new byte[] { 42 }, CollectionOrdering.Matching);
    }

    [Test]
    public async Task Waiting_connections_use_no_thread()
    {
        // The middleware runs on this thread until it waits. If it blocked, the first connection would never return.
        var connections = Enumerable.Range(0, 100).Select(_ => new TestConnection()).ToArray();

        foreach (var connection in connections)
        {
            await Assert.That(connection.Closed.IsCompleted).IsFalse();
            connection.Time.Advance(TimeLimit);
            await connection.Closed.WaitAsync(HangLimit);
            await connection.DisposeAsync();
        }
    }

    [Test]
    [Arguments("")]
    [Arguments("AMQ")]
    public async Task Connection_is_closed_when_the_client_closes_first(string sent)
    {
        await using var connection = new TestConnection();
        await connection.SendAsync(Encoding.Latin1.GetBytes(sent));

        connection.CloseClient();
        await connection.Closed.WaitAsync(HangLimit);

        await Assert.That(connection.Handler).IsNull();
        await Assert.That(connection.LogEntries).IsEmpty();
    }

    [Test]
    public async Task Lost_connection_is_closed_without_an_error()
    {
        await using var connection = new TestConnection();
        await connection.SendAsync("AM"u8.ToArray());

        connection.CloseClient(new ConnectionResetException("Reset by the test."));
        await connection.Closed.WaitAsync(HangLimit);

        await Assert.That(connection.Handler).IsNull();
        await Assert.That(connection.LogEntries).IsEmpty();
    }

    [Test]
    public async Task Waiting_connection_is_closed_when_the_server_stops()
    {
        await using var connection = new TestConnection();
        await connection.SendAsync("AM"u8.ToArray());

        connection.RequestClose();
        await connection.Closed.WaitAsync(HangLimit);

        await Assert.That(connection.Handler).IsNull();
    }

    [Test]
    public async Task Failure_of_a_handler_is_not_hidden()
    {
        await using var connection = new TestConnection(amqp: _ => throw new IOException("From the handler."));

        await connection.SendAsync(AmqpHeader);

        await Assert.That(async () => await connection.Closed.WaitAsync(HangLimit)).Throws<IOException>().WithMessage("From the handler.");
    }

    // The engine recognises a pipe by the types of its ends. Only then can it find a read loop that the pipe has lost.
    [Test]
    public async Task Kestrel_passes_on_the_ends_of_a_pipe()
    {
        var types = new TaskCompletionSource<(Type, Type)>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var server = await SocketServer.StartAsync(connection =>
        {
            types.SetResult((connection.Transport.Input.GetType(), connection.Transport.Output.GetType()));
            return Task.CompletedTask;
        });
        using var hang = new CancellationTokenSource(HangLimit);
        using var client = await ConnectAsync(server.Port, hang.Token);
        await client.GetStream().WriteAsync(AmqpHeader, hang.Token);

        var pipe = new Pipe();
        await Assert.That(await types.Task.WaitAsync(hang.Token)).IsEqualTo((pipe.Reader.GetType(), pipe.Writer.GetType()));
    }

    [Test]
    public async Task One_port_serves_HTTP_and_AMQP_at_the_same_time()
    {
        await using var server = await SocketServer.StartAsync();
        using var hang = new CancellationTokenSource(HangLimit);
        using var firstAmqp = await ConnectAsync(server.Port, hang.Token);
        using var secondAmqp = await ConnectAsync(server.Port, hang.Token);
        using var http = new HttpClient();

        // The first AMQP connection is in its handler, and the second in detection, while HTTP is served.
        await AssertEchoAsync(firstAmqp, [.. AmqpHeader, 1, 2, 3], hang.Token);
        await secondAmqp.GetStream().WriteAsync("AMQ"u8.ToArray(), hang.Token);

        for (var request = 0; request < 2; request++)
        {
            await Assert.That(await http.GetStringAsync($"http://127.0.0.1:{server.Port}/", hang.Token)).IsEqualTo("http response");
        }

        await secondAmqp.GetStream().WriteAsync(AmqpHeader.AsMemory(3), hang.Token);
        await AssertReceivedAsync(secondAmqp, AmqpHeader, hang.Token);
        await AssertEchoAsync(firstAmqp, [4, 5, 6], hang.Token);
    }

    [Test]
    public async Task Request_sent_one_byte_at_a_time_over_a_socket_gets_its_response()
    {
        await using var server = await SocketServer.StartAsync();
        using var hang = new CancellationTokenSource(HangLimit);
        using var client = await ConnectAsync(server.Port, hang.Token);

        // ACL starts like AMQP, so detection needs two bytes.
        foreach (var value in "ACL / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"u8.ToArray())
        {
            await client.GetStream().WriteAsync(new[] { value }, hang.Token);
        }

        using var reader = new StreamReader(client.GetStream(), Encoding.ASCII);
        var response = await reader.ReadToEndAsync(hang.Token);

        await Assert.That(response).StartsWith("HTTP/1.1 200 OK");
        await Assert.That(response).Contains("http response");
    }

    [Test]
    public async Task Invalid_request_over_a_socket_is_refused_by_the_HTTP_pipeline()
    {
        await using var server = await SocketServer.StartAsync();
        using var hang = new CancellationTokenSource(HangLimit);
        using var client = await ConnectAsync(server.Port, hang.Token);

        await client.GetStream().WriteAsync("NOT HTTP\r\n\r\n"u8.ToArray(), hang.Token);

        using var reader = new StreamReader(client.GetStream(), Encoding.ASCII);
        await Assert.That(await reader.ReadToEndAsync(hang.Token)).StartsWith("HTTP/1.1 400 Bad Request");
    }

    [Test]
    public async Task Unknown_protocol_over_a_socket_is_closed()
    {
        await using var server = await SocketServer.StartAsync();
        using var hang = new CancellationTokenSource(HangLimit);
        using var client = await ConnectAsync(server.Port, hang.Token);

        await client.GetStream().WriteAsync(new byte[] { 0x16 }, hang.Token);

        await AssertClosedAsync(client, hang.Token);
    }

    [Test]
    public async Task Silent_connection_over_a_socket_is_closed_by_the_injected_clock()
    {
        await using var server = await SocketServer.StartAsync();
        using var hang = new CancellationTokenSource(HangLimit);
        using var client = await ConnectAsync(server.Port, hang.Token);
        await server.Time.TimerCreated.WaitAsync(hang.Token);

        server.Time.Advance(TimeLimit);

        await AssertClosedAsync(client, hang.Token);
    }

    private static async Task AssertHandledAsync(TestConnection connection, string handler, byte[] sent)
    {
        if (handler == "closed")
        {
            await connection.Closed.WaitAsync(HangLimit);
            await Assert.That(connection.Handler).IsNull();
            return;
        }

        await Assert.That(connection.Handler).IsEqualTo(handler);

        // The client sends nothing more, so this would hang if the handler had to wait for new bytes.
        await Assert.That(await connection.ReceiveAsync(sent.Length)).IsEquivalentTo(sent, CollectionOrdering.Matching);
        await Assert.That(connection.LogEntries).IsEmpty();
    }

    private static async Task<TcpClient> ConnectAsync(int port, CancellationToken cancellationToken)
    {
        var client = new TcpClient(AddressFamily.InterNetwork) { NoDelay = true };

        try
        {
            await client.ConnectAsync(IPAddress.Loopback, port, cancellationToken);
            return client;
        }
        catch
        {
            client.Dispose();
            throw;
        }
    }

    private static async Task AssertEchoAsync(TcpClient client, byte[] bytes, CancellationToken cancellationToken)
    {
        await client.GetStream().WriteAsync(bytes, cancellationToken);
        await AssertReceivedAsync(client, bytes, cancellationToken);
    }

    private static async Task AssertReceivedAsync(TcpClient client, byte[] expected, CancellationToken cancellationToken)
    {
        var received = new byte[expected.Length];
        await client.GetStream().ReadExactlyAsync(received, cancellationToken);
        await Assert.That(received).IsEquivalentTo(expected, CollectionOrdering.Matching);
    }

    private static async Task AssertClosedAsync(TcpClient client, CancellationToken cancellationToken)
    {
        int received;

        try
        {
            received = await client.GetStream().ReadAsync(new byte[1], cancellationToken);
        }
        catch (IOException)
        {
            // Closing with unread bytes resets the connection.
            received = 0;
        }

        await Assert.That(received).IsEqualTo(0);
    }

    /// <summary>One connection in memory. Its pipes run continuations inline, so each step has finished when a call returns.</summary>
    private sealed class TestConnection : IConnectionLifetimeNotificationFeature, IAsyncDisposable
    {
        private readonly Pipe _clientToServer = new(InlineOptions());
        private readonly Pipe _serverToClient = new(InlineOptions());
        private readonly CancellationTokenSource _closeRequested = new();
        private readonly TaskCompletionSource _handlerEnd = new();
        private readonly RecordingLoggerFactory _loggerFactory = new();
        private readonly DefaultConnectionContext _context;

        public TestConnection(ConnectionDelegate? amqp = null, bool readFromStream = false)
        {
            var input = readFromStream ? PipeReader.Create(_clientToServer.Reader.AsStream()) : _clientToServer.Reader;
            _context = new DefaultConnectionContext(
                "test",
                new DuplexPipe(input, _serverToClient.Writer),
                new DuplexPipe(_serverToClient.Reader, _clientToServer.Writer));
            _context.Features.Set<IConnectionLifetimeNotificationFeature>(this);

            var services = new ServiceCollection().AddSingleton<ILoggerFactory>(_loggerFactory).BuildServiceProvider();
            ConnectionDelegate? pipeline = null;

            // Only configures the endpoint. Nothing listens on it.
            new KestrelServerOptions { ApplicationServices = services }.Listen(IPAddress.Loopback, 0, listener =>
            {
                listener.UseRoute127ProtocolDetection(amqp ?? (_ => HandleAsync("amqp")), Time, ProtocolDetection.DefaultTimeLimit);
                listener.Run(_ => HandleAsync("http"));
                pipeline = ((IConnectionBuilder)listener).Build();
            });

            Closed = pipeline!(_context);
        }

        public FakeTimeProvider Time { get; } = new();

        /// <summary>Ends when the middleware returns, which is when Kestrel closes the connection.</summary>
        public Task Closed { get; }

        /// <summary>The handler that the connection reached, or null.</summary>
        public string? Handler { get; private set; }

        public IEnumerable<string> LogEntries => _loggerFactory.Entries;

        CancellationToken IConnectionLifetimeNotificationFeature.ConnectionClosedRequested
        {
            get => _closeRequested.Token;
            set => throw new NotSupportedException();
        }

        public void RequestClose() => _closeRequested.Cancel();

        public async Task SendAsync(byte[] bytes) => await _clientToServer.Writer.WriteAsync(bytes);

        public void CloseClient(Exception? exception = null) => _clientToServer.Writer.Complete(exception);

        /// <summary>Reads as the handler does.</summary>
        public async Task<byte[]> ReceiveAsync(int count)
        {
            var result = await _context.Transport.Input.ReadAtLeastAsync(count).AsTask().WaitAsync(HangLimit);
            var bytes = result.Buffer.ToArray();
            _context.Transport.Input.AdvanceTo(result.Buffer.End);
            return bytes;
        }

        public async ValueTask DisposeAsync()
        {
            _handlerEnd.TrySetResult();
            await _clientToServer.Writer.CompleteAsync();
            await _context.DisposeAsync();
            _closeRequested.Dispose();
        }

        private Task HandleAsync(string handler)
        {
            Handler = handler;
            return _handlerEnd.Task;
        }

        void IConnectionLifetimeNotificationFeature.RequestClose() => RequestClose();

        private static PipeOptions InlineOptions() =>
            new(readerScheduler: PipeScheduler.Inline, writerScheduler: PipeScheduler.Inline, useSynchronizationContext: false);
    }

    private sealed class DuplexPipe(PipeReader input, PipeWriter output) : IDuplexPipe
    {
        public PipeReader Input => input;

        public PipeWriter Output => output;
    }

    /// <summary>One loopback endpoint with the host settings of the server, an HTTP handler and an AMQP stub that echoes.</summary>
    private sealed class SocketServer(WebApplication app, int port, TimerSignalTimeProvider time) : IAsyncDisposable
    {
        public int Port => port;

        public TimerSignalTimeProvider Time => time;

        public static async Task<SocketServer> StartAsync(ConnectionDelegate? amqp = null)
        {
            var time = new TimerSignalTimeProvider();
            ListenOptions? endpoint = null;
            var builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions());

            builder.WebHost.UseKestrelCore().ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0, listener =>
            {
                endpoint = listener;
                listener.Protocols = HttpProtocols.Http1;
                listener.UseRoute127ProtocolDetection(amqp ?? EchoAsync, time, ProtocolDetection.DefaultTimeLimit);
            }));

            var app = builder.Build();
            app.Run(context => context.Response.WriteAsync("http response"));

            try
            {
                await app.StartAsync();
                return new SocketServer(app, endpoint!.IPEndPoint!.Port, time);
            }
            catch
            {
                await app.DisposeAsync();
                throw;
            }
        }

        public ValueTask DisposeAsync() => app.DisposeAsync();

        private static async Task EchoAsync(ConnectionContext connection)
        {
            try
            {
                await connection.Transport.Input.CopyToAsync(connection.Transport.Output, connection.ConnectionClosed);
            }
            catch (Exception exception) when (exception is OperationCanceledException or IOException)
            {
                // The client or the server closed the connection.
            }
        }
    }

    /// <summary>A controlled clock that tells when the first connection has started its time limit.</summary>
    private sealed class TimerSignalTimeProvider : FakeTimeProvider
    {
        private readonly TaskCompletionSource _timerCreated = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task TimerCreated => _timerCreated.Task;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = base.CreateTimer(callback, state, dueTime, period);
            _timerCreated.TrySetResult();
            return timer;
        }
    }

    private sealed class RecordingLoggerFactory : ILoggerFactory
    {
        public ConcurrentQueue<string> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new Logger(categoryName, Entries);

        public void AddProvider(ILoggerProvider provider)
        {
        }

        public void Dispose()
        {
        }

        private sealed class Logger(string category, ConcurrentQueue<string> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                entries.Enqueue($"{logLevel} {category} {formatter(state, exception)}");
        }
    }
}

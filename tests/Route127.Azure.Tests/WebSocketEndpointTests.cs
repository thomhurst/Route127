using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp.ProtocolTests;
using Route127.Azure.Broker;
using Route127.Tests.Shared;

namespace Route127.Azure.Tests;

/// <summary>AMQP over WebSockets, and AMQP and HTTP on one port, through Kestrel. The rules are in issue #37.</summary>
[NotInParallel]
public class WebSocketEndpointTests
{
    private const string Path = "/$servicebus/websocket";

    private const string ConfigJson =
        """{ "UserConfig": { "Namespaces": [{ "Name": "sbemulatorns", "Queues": [{ "Name": "queue" }] }] } }""";

    // Only stops a broken test from hanging. No assertion depends on its length.
    private static TimeSpan HangLimit => TestWait.Limit;

    private static readonly TimeSpan DetectionLimit = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan CloseLimit = TimeSpan.FromSeconds(2);

    // Twice the idle time-out that the engine announces. It holds also when the client asks for none.
    private static readonly TimeSpan SilenceLimit = TimeSpan.FromSeconds(240);

    public enum Listener
    {
        Amqp,
        Http,
    }

    [Test]
    public async Task Health_and_amqp_answer_on_the_amqp_port_at_the_same_time()
    {
        await using var server = await StartAsync();
        await using var client = CreateClient(server.AmqpPort, ServiceBusTransportType.AmqpTcp);
        await client.CreateSender("queue").SendMessageAsync(new ServiceBusMessage("before"));

        using var http = new HttpClient();
        using var response = await http.GetAsync($"http://127.0.0.1:{server.AmqpPort}/health");

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        var received = await client.CreateReceiver("queue").ReceiveMessageAsync(HangLimit);
        await Assert.That(received.Body.ToString()).IsEqualTo("before");
    }

    [Test]
    public async Task Connection_to_the_amqp_port_that_sends_nothing_is_closed_after_10_seconds()
    {
        var time = new TimerRecordingTimeProvider();
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConnectionTime = time });
        using var client = await ConnectAsync(server.AmqpPort);
        await time.WaitForTimerAsync(DetectionLimit);
        var read = client.GetStream().ReadAsync(new byte[1]).AsTask();

        time.Advance(DetectionLimit - TimeSpan.FromMilliseconds(1));
        await Assert.That(read.IsCompleted).IsFalse();

        time.Advance(TimeSpan.FromMilliseconds(1));
        await Assert.That(await read.WaitAsync(HangLimit)).IsEqualTo(0);
    }

    // The upgrade table in issue #37.
    [Test]
    [Arguments(Path, "amqp", "amqp")]
    [Arguments(Path, "AMQPWSB10", "AMQPWSB10")]
    [Arguments(Path + "/", "amqp", "amqp")]
    [Arguments(Path + "/", "AMQPWSB10", "AMQPWSB10")]
    [Arguments("/$ServiceBus/WebSocket", "amqp", "amqp")]
    [Arguments("/%24servicebus/websocket", "amqp", "amqp")]
    [Arguments(Path, "amqp, AMQPWSB10", "amqp")]
    [Arguments(Path, "AMQPWSB10, amqp", "AMQPWSB10")]
    [Arguments(Path, "mqtt, AMQPWSB10, amqp", "AMQPWSB10")]
    [Arguments(Path, null, null)]
    public async Task Upgrade_is_accepted_with_the_first_known_subprotocol(string path, string? requested, string? expected)
    {
        await using var server = await StartAsync();

        foreach (var port in new[] { server.AmqpPort, server.HttpPort })
        {
            using var client = await ConnectAsync(port);
            var response = await SendRequestAsync(client, path, requested is null ? [] : [$"Sec-WebSocket-Protocol: {requested}"]);

            await Assert.That(response.Status).IsEqualTo(101);
            await Assert.That(response.Headers.GetValueOrDefault("Sec-WebSocket-Protocol")).IsEqualTo(expected);
        }
    }

    [Test]
    public async Task Upgrade_accepts_any_origin_and_agrees_to_no_extension()
    {
        await using var server = await StartAsync();
        using var client = await ConnectAsync(server.AmqpPort);

        var response = await SendRequestAsync(
            client, Path, ["Origin: https://example.com", "Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits"]);

        await Assert.That(response.Status).IsEqualTo(101);
        await Assert.That(response.Headers.ContainsKey("Sec-WebSocket-Extensions")).IsFalse();
    }

    [Test]
    [Arguments("mqtt")]
    [Arguments("mqtt, soap")]
    [Arguments("AMQP")]
    public async Task Upgrade_with_only_unknown_subprotocols_gets_400(string requested)
    {
        await using var server = await StartAsync();
        using var client = await ConnectAsync(server.AmqpPort);

        var response = await SendRequestAsync(client, Path, [$"Sec-WebSocket-Protocol: {requested}"]);

        await Assert.That(response.Status).IsEqualTo(400);
    }

    [Test]
    [Arguments("GET", "1.1", false)]
    [Arguments("POST", "1.1", true)]
    [Arguments("GET", "1.0", true)]
    public async Task Request_that_is_no_upgrade_gets_400(string method, string version, bool withUpgradeHeaders)
    {
        await using var server = await StartAsync();
        using var client = await ConnectAsync(server.HttpPort);

        var response = await SendRequestAsync(client, Path, ["Content-Length: 0"], method, version, withUpgradeHeaders);

        await Assert.That(response.Status).IsEqualTo(400);
    }

    [Test]
    [Arguments("/$servicebus/websocket/other")]
    [Arguments("/$servicebus/websockets")]
    [Arguments("/$servicebus")]
    public async Task Upgrade_on_another_path_is_not_accepted(string path)
    {
        await using var server = await StartAsync();
        using var client = await ConnectAsync(server.HttpPort);

        await Assert.That((await SendRequestAsync(client, path, [])).Status).IsGreaterThanOrEqualTo(400);
    }

    [Test]
    public async Task Upgrade_above_the_limit_is_refused_until_a_websocket_closes()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { MaxWebSocketConnections = 1 });
        using var first = await ConnectWebSocketAsync(server.AmqpPort);

        // The limit is for both listeners together, and the connection stays usable for HTTP.
        foreach (var port in new[] { server.AmqpPort, server.HttpPort })
        {
            using var refused = await ConnectAsync(port);
            var response = await SendRequestAsync(refused, Path, ["Sec-WebSocket-Protocol: amqp"]);

            await Assert.That(response.Status).IsEqualTo(503);
            await Assert.That(response.Headers.Keys).DoesNotContain("Upgrade");
            await Assert.That(response.Headers.Keys).DoesNotContain("Sec-WebSocket-Accept");
            await Assert.That(response.Headers.Keys).DoesNotContain("Sec-WebSocket-Protocol");
        }

        using (var hang = new CancellationTokenSource(HangLimit))
        {
            await first.CloseAsync(WebSocketCloseStatus.NormalClosure, null, hang.Token);
        }

        // Kestrel frees the place after the request has ended, and has no event for it. Only another upgrade shows it.
        var deadline = DateTime.UtcNow + HangLimit;
        while (true)
        {
            using var next = await ConnectAsync(server.HttpPort);
            if ((await SendRequestAsync(next, Path, [])).Status == 101)
            {
                break;
            }

            await Assert.That(DateTime.UtcNow).IsLessThan(deadline);
            await Task.Delay(20);
        }
    }

    [Test]
    public async Task Refused_upgrades_are_logged_at_most_once_a_minute()
    {
        var time = new FakeTimeProvider();
        using var log = new RecordingLoggerFactory();
        await using var server = await EmulatorServer.StartAsync(
            new EmulatorServerOptions { MaxWebSocketConnections = 1, ConnectionTime = time, LoggerFactory = log });
        using var first = await ConnectWebSocketAsync(server.HttpPort);

        for (var i = 0; i < 3; i++)
        {
            await RefuseAsync();
        }

        await Assert.That(GetWarnings().Length).IsEqualTo(1);

        time.Advance(TimeSpan.FromMinutes(1));
        await RefuseAsync();

        var warnings = GetWarnings();
        await Assert.That(warnings.Length).IsEqualTo(2);
        await Assert.That(warnings[0]).EndsWith(": 0.");
        await Assert.That(warnings[1]).EndsWith(": 2.");

        async Task RefuseAsync()
        {
            using var refused = await ConnectAsync(server.HttpPort);
            await Assert.That((await SendRequestAsync(refused, Path, [])).Status).IsEqualTo(503);
        }

        string[] GetWarnings() => [.. log.Entries.Where(entry => entry.Contains("Refused the WebSocket", StringComparison.Ordinal))];
    }

    [Test]
    public async Task Silent_websocket_is_closed_by_the_limit_of_the_engine()
    {
        var time = new TimerRecordingTimeProvider();
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConnectionTime = time });
        using var webSocket = await ConnectWebSocketAsync(server.HttpPort);
        await time.WaitForTimerAsync(SilenceLimit);

        time.Advance(SilenceLimit);

        using var hang = new CancellationTokenSource(HangLimit);
        while ((await webSocket.ReceiveAsync(new byte[1024], hang.Token)).MessageType != WebSocketMessageType.Close)
        {
        }
    }

    [Test]
    [Arguments(Listener.Amqp)]
    [Arguments(Listener.Http)]
    public async Task Sdk_sends_and_receives_200_KB_over_a_websocket(Listener listener)
    {
        await using var server = await StartAsync();
        await using var client = CreateClient(GetPort(server, listener), ServiceBusTransportType.AmqpWebSockets);
        var body = new byte[200 * 1024];
        new Random(1).NextBytes(body);

        await client.CreateSender("queue").SendMessageAsync(new ServiceBusMessage(body));

        await using var receiver = client.CreateReceiver("queue");
        var received = await receiver.ReceiveMessageAsync(HangLimit);
        await Assert.That(received.Body.ToMemory().Span.SequenceEqual(body)).IsTrue();
        await receiver.CompleteMessageAsync(received);
    }

    // The Java client advertises 4,096 bytes on this transport.
    [Test]
    public async Task Frames_respect_the_largest_frame_of_the_client()
    {
        await using var server = await StartAsync();
        await using (var sender = CreateClient(server.AmqpPort, ServiceBusTransportType.AmqpWebSockets))
        {
            await sender.CreateSender("queue").SendMessageAsync(new ServiceBusMessage(new byte[20_000]));
        }

        using var webSocket = await ConnectWebSocketAsync(server.AmqpPort);
        await using var pipe = new WebSocketPipe(webSocket, TimeProvider.System);
        var client = new ProtocolClient(pipe);
        await client.BeginAsync(Frames.Open(maxFrameSize: 4096));
        await client.AttachReceiverAsync();
        await client.SendAsync(Frames.LinkFlow(0, credit: 1));

        var transfers = 0;
        var received = 0;
        while (true)
        {
            var transfer = await client.ExpectAsync<Transfer>();
            transfers++;
            received += transfer.Payload.Length;
            await Assert.That(transfer.Payload.Length).IsLessThan(4096);
            if (!transfer.More)
            {
                break;
            }
        }

        await Assert.That(received).IsGreaterThan(20_000);
        await Assert.That(transfers).IsGreaterThan(4);
    }

    [Test]
    public async Task Regular_close_ends_with_1000()
    {
        await using var server = await StartAsync();
        using var webSocket = await ConnectWebSocketAsync(server.AmqpPort);
        await using (var pipe = new WebSocketPipe(webSocket, TimeProvider.System))
        {
            var client = new ProtocolClient(pipe);
            await client.OpenAsync();
            await client.CloseAsync();
            await Assert.That(webSocket.CloseStatus).IsEqualTo(WebSocketCloseStatus.NormalClosure);
        }

        await WaitForNoConnectionAsync(server);
    }

    [Test]
    public async Task Text_message_ends_with_1003()
    {
        await using var server = await StartAsync();
        using var webSocket = await ConnectWebSocketAsync(server.AmqpPort);
        using var hang = new CancellationTokenSource(HangLimit);

        await webSocket.SendAsync("AMQP"u8.ToArray(), WebSocketMessageType.Text, true, hang.Token);
        while ((await webSocket.ReceiveAsync(new byte[1024], hang.Token)).MessageType != WebSocketMessageType.Close)
        {
        }

        await Assert.That(webSocket.CloseStatus).IsEqualTo(WebSocketCloseStatus.InvalidMessageType);
    }

    [Test]
    public async Task Client_that_never_answers_the_close_is_disconnected_after_2_seconds()
    {
        var time = new TimerRecordingTimeProvider();
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ConnectionTime = time });
        using var client = await ConnectAsync(server.AmqpPort);
        await SendRequestAsync(client, Path, []);

        // An AMQP header with a wrong version, in a masked frame with a mask of zeros. The server answers with its header and ends.
        await client.GetStream().WriteAsync((byte[])[0x82, 0x88, 0, 0, 0, 0, .. "AMQP"u8, 0, 9, 9, 9]);
        await time.WaitForTimerAsync(CloseLimit);
        time.Advance(CloseLimit);

        await ReadToEndAsync(client);
    }

    [Test]
    public async Task Client_that_stops_reading_gets_everything_when_it_reads_again()
    {
        const int Count = 40;
        await using var server = await StartAsync();
        await using var sender = CreateClient(server.AmqpPort, ServiceBusTransportType.AmqpTcp);
        for (var i = 0; i < Count; i++)
        {
            await sender.CreateSender("queue").SendMessageAsync(new ServiceBusMessage(new byte[200_000]));
        }

        using var webSocket = await ConnectWebSocketAsync(server.HttpPort);
        await using var pipe = new WebSocketPipe(webSocket, TimeProvider.System);
        var client = new ProtocolClient(pipe);
        await client.BeginAsync();
        await client.AttachReceiverAsync();

        // 8 MB, which is more than the buffers of both sides hold. The client reads none of it until the server has stopped.
        await client.SendAsync(Frames.LinkFlow(0, credit: Count));
        var queue = GetQueue(server);
        await WaitUntilStableAsync(() => queue.LockCounts.Locks);
        await Assert.That(queue.LockCounts.Locks).IsLessThan(Count);

        for (var messages = 0; messages < Count;)
        {
            if (!(await client.ExpectAsync<Transfer>()).More)
            {
                messages++;
            }
        }
    }

    [Test]
    [Arguments(ServiceBusTransportType.AmqpTcp)]
    [Arguments(ServiceBusTransportType.AmqpWebSockets)]
    public async Task Stop_closes_an_open_connection_without_reaching_the_limit(ServiceBusTransportType transport)
    {
        await using var server = await StartAsync();
        await using var client = CreateClient(server.AmqpPort, transport);
        await client.CreateSender("queue").SendMessageAsync(new ServiceBusMessage());

        // Half of this limit is longer than the time that the test waits.
        await server.StopAsync(HangLimit * 4).WaitAsync(HangLimit);
    }

    [Test]
    public async Task Closing_a_client_whose_receive_waits_leaves_no_consumer()
    {
        await using var server = await StartAsync();
        var client = CreateClient(server.AmqpPort, ServiceBusTransportType.AmqpWebSockets);
        var receive = client.CreateReceiver("queue").ReceiveMessageAsync(HangLimit);
        var queue = GetQueue(server);
        await WaitUntilAsync(() => queue.ConsumerCount == 1);

        await client.DisposeAsync();

        await WaitForNoConnectionAsync(server);
        await Assert.That(queue.ConsumerCount).IsEqualTo(0);
        try
        {
            await receive.WaitAsync(HangLimit);
        }
        catch (Exception exception) when (exception is OperationCanceledException or ServiceBusException or ObjectDisposedException)
        {
            // How the client ends the call is its own affair.
        }
    }

    private static Task<EmulatorServer> StartAsync() => EmulatorServer.StartAsync(new EmulatorServerOptions { ConfigJson = ConfigJson });

    private static int GetPort(EmulatorServer server, Listener listener) => listener == Listener.Amqp ? server.AmqpPort : server.HttpPort;

    private static MessageEntity GetQueue(EmulatorServer server)
    {
        server.Broker.TryGetEntity("queue", out var entity);
        return (MessageEntity)entity!;
    }

    private static ServiceBusClient CreateClient(int port, ServiceBusTransportType transport) => new(
        $"Endpoint=sb://localhost:{port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
        new ServiceBusClientOptions { TransportType = transport });

    private static async Task<ClientWebSocket> ConnectWebSocketAsync(int port)
    {
        using var hang = new CancellationTokenSource(HangLimit);
        var client = new ClientWebSocket();
        client.Options.AddSubProtocol("amqp");
        await client.ConnectAsync(new Uri($"ws://127.0.0.1:{port}{Path}"), hang.Token);
        return client;
    }

    private static async Task<TcpClient> ConnectAsync(int port)
    {
        var client = new TcpClient(AddressFamily.InterNetwork);
        await client.ConnectAsync(IPAddress.Loopback, port);
        return client;
    }

    /// <summary>Sends a request, by default a WebSocket upgrade, and reads the status line and headers of the response.</summary>
    private static async Task<(int Status, Dictionary<string, string> Headers)> SendRequestAsync(
        TcpClient client, string path, string[] headers, string method = "GET", string version = "1.1", bool withUpgradeHeaders = true)
    {
        string[] upgrade = withUpgradeHeaders
            ? ["Connection: Upgrade", "Upgrade: websocket", "Sec-WebSocket-Version: 13", "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ=="]
            : [];
        string[] lines = [$"{method} {path} HTTP/{version}", "Host: localhost", .. upgrade, .. headers, "", ""];
        using var hang = new CancellationTokenSource(HangLimit);
        var stream = client.GetStream();
        await stream.WriteAsync(Encoding.ASCII.GetBytes(string.Join("\r\n", lines)), hang.Token);

        // One byte at a time, so that the bytes after the headers stay in the stream.
        var response = new StringBuilder();
        var next = new byte[1];
        while (!response.ToString().EndsWith("\r\n\r\n", StringComparison.Ordinal))
        {
            await stream.ReadExactlyAsync(next, hang.Token);
            response.Append((char)next[0]);
        }

        var received = response.ToString().Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
        return (
            int.Parse(received[0].Split(' ')[1]),
            received[1..].Select(line => line.Split(": ", 2)).ToDictionary(pair => pair[0], pair => pair[1], StringComparer.OrdinalIgnoreCase));
    }

    private static async Task ReadToEndAsync(TcpClient client)
    {
        using var hang = new CancellationTokenSource(HangLimit);
        try
        {
            await client.GetStream().CopyToAsync(Stream.Null, hang.Token);
        }
        catch (IOException)
        {
            // An aborted connection is reset instead of closed.
        }
    }

    private static Task WaitForNoConnectionAsync(EmulatorServer server) => WaitUntilAsync(() => server.Amqp.Resolver.ConnectionCount == 0);

    /// <summary>Waits for a condition that has no event. The pause only sets how often it looks, so no result depends on it.</summary>
    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var hang = new CancellationTokenSource(HangLimit);
        while (!condition())
        {
            await Task.Delay(20, hang.Token);
        }
    }

    /// <summary>
    /// Waits until a number is above zero and has been the same for a while. Nothing reports that the server is blocked. On a slow
    /// machine this can return too early, when the number is still lower, so callers may only assert an upper limit.
    /// </summary>
    private static async Task WaitUntilStableAsync(Func<int> number)
    {
        var last = -1;
        var same = 0;
        await WaitUntilAsync(() =>
        {
            var current = number();
            same = current == last ? same + 1 : 0;
            last = current;
            return current > 0 && same >= 10;
        });
    }

    /// <summary>A clock that shows when the server has started to wait.</summary>
    private sealed class TimerRecordingTimeProvider : FakeTimeProvider
    {
        private readonly ConcurrentBag<TimeSpan> _timers = [];

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = base.CreateTimer(callback, state, dueTime, period);
            _timers.Add(dueTime);
            return timer;
        }

        public Task WaitForTimerAsync(TimeSpan dueTime) => WaitUntilAsync(() => _timers.Contains(dueTime));
    }
}

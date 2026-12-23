using System.Net;
using System.Net.Sockets;
using System.Text;
using Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Route127.Azure.Broker;

namespace Route127.Azure.Tests;

// Not parallel, because another server could take a port that a test expects to be free.
[NotInParallel]
public class EmulatorServerTests
{
    private const string HealthyBody = """{"status":"healthy","message":"Service is healthy."}""";
    private const string UnhealthyBody = """{"status":"unhealthy","message":"Service not available. Please try after some time."}""";

    // Only stops a broken test from hanging. No assertion depends on its length.
    private static readonly TimeSpan HangLimit = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan StopLimit = TimeSpan.FromSeconds(10);

    [Test]
    public async Task Port_0_gives_two_different_ports_that_accept_connections()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());

        await Assert.That(server.AmqpPort).IsNotEqualTo(0);
        await Assert.That(server.HttpPort).IsNotEqualTo(0);
        await Assert.That(server.AmqpPort).IsNotEqualTo(server.HttpPort);

        using var amqp = await ConnectAsync(server.AmqpPort);
        using var http = await ConnectAsync(server.HttpPort);
    }

    [Test]
    public async Task Listening_on_all_interfaces_accepts_IPv4()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { ListenAddress = IPAddress.IPv6Any });

        using var amqp = await ConnectAsync(server.AmqpPort);
        await AssertHealthAsync(server, HttpStatusCode.OK, HealthyBody);
    }

    [Test]
    public async Task Stopping_one_server_does_not_affect_another()
    {
        await using var first = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        await using var second = await EmulatorServer.StartAsync(new EmulatorServerOptions());

        await first.StopAsync(StopLimit);

        await AssertHealthAsync(second, HttpStatusCode.OK, HealthyBody);
        using var amqp = await ConnectAsync(second.AmqpPort);
        await AssertRefusedAsync(first.AmqpPort);
        await AssertRefusedAsync(first.HttpPort);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task Start_throws_and_releases_the_other_listener_when_a_port_is_in_use(bool amqpPortInUse)
    {
        using var occupied = new TcpListener(IPAddress.Loopback, 0);
        occupied.Start();
        var occupiedPort = ((IPEndPoint)occupied.LocalEndpoint).Port;
        var otherPort = GetFreePort();

        var options = new EmulatorServerOptions
        {
            AmqpPort = amqpPortInUse ? occupiedPort : otherPort,
            HttpPort = amqpPortInUse ? otherPort : occupiedPort,
        };

        await Assert.That(async () => await EmulatorServer.StartAsync(options)).Throws<IOException>();
        await AssertRefusedAsync(otherPort);
    }

    [Test]
    public async Task Connection_over_the_limit_of_a_listener_is_closed()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { MaxConnectionsPerListener = 1 });
        using var first = await ConnectAsync(server.HttpPort);

        // A finished request shows that the server has accepted the connection. HTTP/1.1 then keeps it open.
        await first.GetStream().WriteAsync("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"u8.ToArray());
        await ReadUntilAsync(first.GetStream(), HealthyBody);

        using var second = await ConnectAsync(server.HttpPort);
        await AssertClosedAsync(second);

        // The first connection still works, and the AMQP listener has its own limit.
        await first.GetStream().WriteAsync("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"u8.ToArray());
        await ReadUntilAsync(first.GetStream(), HealthyBody);
        using var amqp = await ConnectAsync(server.AmqpPort);
        await ExchangeAmqpHeadersAsync(amqp);
    }

    [Test]
    public async Task Stop_can_be_called_twice()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());

        await Task.WhenAll(server.StopAsync(StopLimit), server.StopAsync(StopLimit));
        await server.StopAsync(StopLimit);

        await AssertRefusedAsync(server.HttpPort);
    }

    [Test]
    public async Task Stop_closes_an_idle_connection()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        using var client = await ConnectAsync(server.HttpPort);

        // A finished request shows that the server has accepted the connection. HTTP/1.1 then keeps it open.
        await client.GetStream().WriteAsync("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"u8.ToArray());
        await ReadUntilAsync(client.GetStream(), HealthyBody);

        await server.StopAsync(StopLimit);

        await AssertClosedAsync(client);
    }

    [Test]
    public async Task Stop_aborts_a_connection_that_does_not_finish_in_time()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        using var client = await ConnectAsync(server.HttpPort);

        await client.GetStream().WriteAsync("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"u8.ToArray());
        await ReadUntilAsync(client.GetStream(), HealthyBody);
        await client.GetStream().WriteAsync("GET /health HTTP/1.1\r\n"u8.ToArray());

        await server.StopAsync(TimeSpan.FromMilliseconds(200)).WaitAsync(HangLimit);

        await AssertClosedAsync(client);
    }

    [Test]
    public async Task Dispose_stops_the_server()
    {
        var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());

        await server.DisposeAsync();

        await AssertRefusedAsync(server.AmqpPort);
        await AssertRefusedAsync(server.HttpPort);
    }

    [Test]
    public async Task Health_is_503_before_ready_200_when_ready_and_503_while_stopping()
    {
        await using var server = await EmulatorServer.StartListenersAsync(new EmulatorServerOptions());
        await AssertHealthAsync(server, HttpStatusCode.ServiceUnavailable, UnhealthyBody);

        server.Readiness.SetReady();
        await AssertHealthAsync(server, HttpStatusCode.OK, HealthyBody);

        server.Readiness.SetStopping();
        await AssertHealthAsync(server, HttpStatusCode.ServiceUnavailable, UnhealthyBody);
    }

    [Test]
    public async Task Stop_makes_the_server_unready_at_once()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());

        var stop = server.StopAsync(StopLimit);

        await Assert.That(server.Readiness.IsReady).IsFalse();
        await stop;
    }

    // A connection that only exchanged headers has nothing to finish, so the stop does not wait for the limit.
    [Test]
    public async Task Stop_closes_an_idle_AMQP_connection_without_a_warning()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { LoggerFactory = loggerFactory });
        using var client = await ConnectAsync(server.AmqpPort);
        await ExchangeAmqpHeadersAsync(client);

        await server.StopAsync(HangLimit);

        // The server had offered its SASL mechanisms.
        using var hang = new CancellationTokenSource(HangLimit);
        await client.GetStream().CopyToAsync(Stream.Null, hang.Token);
        await Assert.That(loggerFactory.Entries.Where(entry => entry.StartsWith("Warning", StringComparison.Ordinal))).IsEmpty();
    }

    [Test]
    public async Task Start_and_stop_are_logged()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { LoggerFactory = loggerFactory });
        await server.StopAsync(HangLimit);

        const string Category = "Information Route127.Azure.EmulatorServer ";
        var entries = loggerFactory.Entries.Where(entry => entry.StartsWith(Category, StringComparison.Ordinal)).Select(entry => entry[Category.Length..]).ToArray();
        await Assert.That(entries.Length).IsEqualTo(3);
        await Assert.That(entries[0]).Matches(
            $@"^Route127\.Azure \d+\.\d+\.\d+(-[\w.-]+)? \(commit \w+\) is listening for AMQP on port {server.AmqpPort} and HTTP on port {server.HttpPort}, with the (server|workstation) garbage collector\.$");
        await Assert.That(entries[1]).IsEqualTo("The server is stopping.");
        await Assert.That(entries[2]).IsEqualTo("The server has stopped.");
    }

    [Test]
    public async Task Broken_logger_does_not_prevent_a_start_or_a_stop()
    {
        using var loggerFactory = new RecordingLoggerFactory { BrokenCategory = "Route127.Azure.EmulatorServer" };
        var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { LoggerFactory = loggerFactory });

        await server.StopAsync(StopLimit).WaitAsync(HangLimit);

        await Assert.That(async () => await ConnectAsync(server.AmqpPort)).Throws<SocketException>();
    }

    [Test]
    public async Task Broken_logger_does_not_make_the_operation_of_a_client_fail()
    {
        using var loggerFactory = new RecordingLoggerFactory { BrokenCategory = "Route127." };
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { LoggerFactory = loggerFactory });
        await Assert.That(server.Broker.Namespace.CreateQueue(new QueueDescription("queue")).Error.IsSuccess).IsTrue();
        await using var client = new ServiceBusClient(
            $"Endpoint=sb://localhost:{server.AmqpPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;",
            new ServiceBusClientOptions { RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = HangLimit } });
        await using var sender = client.CreateSender("queue");
        await using var receiver = client.CreateReceiver("queue");

        await sender.SendMessageAsync(new ServiceBusMessage("text"));
        var message = await receiver.ReceiveMessageAsync(HangLimit);
        // Over $management.
        await receiver.RenewMessageLockAsync(message);
        await receiver.CompleteMessageAsync(message);

        await Assert.That(await receiver.PeekMessageAsync()).IsNull();
    }

    [Test]
    public async Task Warnings_about_unknown_protocols_are_limited_and_debug_has_the_others()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { LoggerFactory = loggerFactory });

        for (var i = 0; i < 12; i++)
        {
            using var client = await ConnectAsync(server.AmqpPort);
            await client.GetStream().WriteAsync((byte[])[i == 0 ? (byte)0x16 : (byte)0x0A]);
            try
            {
                await client.GetStream().ReadAsync(new byte[1]).AsTask().WaitAsync(HangLimit);
            }
            catch (IOException)
            {
                // Closing with unread bytes resets the connection.
            }
        }

        const string Category = "Route127.Azure.ProtocolDetection ";
        await Assert.That(loggerFactory.Entries.Count(entry => entry.StartsWith("Warning " + Category, StringComparison.Ordinal))).IsEqualTo(10);
        await Assert.That(loggerFactory.Entries.Count(entry => entry.StartsWith("Debug " + Category, StringComparison.Ordinal))).IsEqualTo(2);
    }

    [Test]
    public async Task Stop_that_reaches_its_limit_logs_a_warning()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { LoggerFactory = loggerFactory });
        using var client = await ConnectAsync(server.AmqpPort);

        // Opens a connection and then never answers the close of the server.
        await client.GetStream().WriteAsync((byte[])
        [
            .. "AMQP"u8, 3, 1, 0, 0,
            0, 0, 0, 25, 2, 1, 0, 0, 0x00, 0x53, 0x41, 0xc0, 12, 1, 0xa3, 9, .. "ANONYMOUS"u8,
            .. "AMQP"u8, 0, 1, 0, 0,
            0, 0, 0, 17, 2, 0, 0, 0, 0x00, 0x53, 0x10, 0xc0, 4, 1, 0xa1, 1, (byte)'c',
        ]);
        await ReadUntilAsync(client.GetStream(), "Route127.Azure");

        await server.StopAsync(TimeSpan.FromMilliseconds(200)).WaitAsync(HangLimit);

        await Assert.That(loggerFactory.Entries).Contains(
            "Warning Route127.Azure.EmulatorServer Some connections did not close within 100 ms after the server was asked to stop, so they were aborted.");
    }

    [Test]
    public async Task Stop_does_not_dispose_the_logger_factory_of_the_caller()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { LoggerFactory = loggerFactory });

        await server.StopAsync(StopLimit);

        await Assert.That(loggerFactory.IsDisposed).IsFalse();
    }

    // The host registers signal handlers only through its lifetime service. Sending a real signal is not possible here,
    // because the test platform also handles it and ends the test run.
    [Test]
    public async Task Start_replaces_the_console_lifetime_that_handles_process_signals()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());

        await Assert.That(server.Services.GetServices<IHostLifetime>().Single()).IsTypeOf<EmbeddedHostLifetime>();
    }

    [Test]
    public async Task Server_writes_nothing_to_the_console()
    {
        var originalOut = Console.Out;
        var originalError = Console.Error;
        using var output = new StringWriter();
        using var synchronized = TextWriter.Synchronized(output);

#pragma warning disable TUnit0055 // The test runs alone and restores the writers.
        Console.SetOut(synchronized);
        Console.SetError(synchronized);

        try
        {
            await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
            using var client = await ConnectAsync(server.AmqpPort);
            await ExchangeAmqpHeadersAsync(client);
            await server.StopAsync(StopLimit);
        }
        finally
        {
            Console.SetOut(originalOut);
            Console.SetError(originalError);
        }
#pragma warning restore TUnit0055

        await Assert.That(output.ToString()).IsEmpty();
    }

    private static async Task AssertHealthAsync(EmulatorServer server, HttpStatusCode status, string body)
    {
        using var client = new HttpClient();
        using var response = await client.GetAsync($"http://127.0.0.1:{server.HttpPort}/health");

        await Assert.That(response.StatusCode).IsEqualTo(status);
        await Assert.That(await response.Content.ReadAsStringAsync()).IsEqualTo(body);
        await Assert.That(response.Content.Headers.ContentType?.ToString()).IsEqualTo("application/json; charset=utf-8");
    }

    private static async Task AssertRefusedAsync(int port)
    {
        await Assert.That(async () =>
        {
            using var client = await ConnectAsync(port);
        }).Throws<SocketException>();
    }

    private static async Task AssertClosedAsync(TcpClient client)
    {
        using var hang = new CancellationTokenSource(HangLimit);
        int received;

        try
        {
            received = await client.GetStream().ReadAsync(new byte[64], hang.Token);
        }
        catch (IOException)
        {
            // An aborted connection is reset instead of closed.
            received = 0;
        }

        await Assert.That(received).IsEqualTo(0);
    }

    /// <summary>Checks that the AMQP engine runs the connection: it answers a SASL header with its own.</summary>
    private static async Task ExchangeAmqpHeadersAsync(TcpClient client)
    {
        using var hang = new CancellationTokenSource(HangLimit);
        byte[] header = [.. "AMQP"u8, 3, 1, 0, 0];
        var answer = new byte[header.Length];

        await client.GetStream().WriteAsync(header, hang.Token);
        await client.GetStream().ReadExactlyAsync(answer, hang.Token);

        await Assert.That(answer).IsEquivalentTo(header);
    }

    private static async Task ReadUntilAsync(NetworkStream stream, string expected)
    {
        using var hang = new CancellationTokenSource(HangLimit);
        var text = new StringBuilder();
        var buffer = new byte[1024];

        while (!text.ToString().Contains(expected, StringComparison.Ordinal))
        {
            var count = await stream.ReadAsync(buffer, hang.Token);
            if (count == 0)
            {
                throw new EndOfStreamException($"The connection closed after: {text}");
            }

            text.Append(Encoding.ASCII.GetString(buffer, 0, count));
        }
    }

    private static async Task<TcpClient> ConnectAsync(int port)
    {
        var client = new TcpClient(AddressFamily.InterNetwork);

        try
        {
            await client.ConnectAsync(IPAddress.Loopback, port);
            return client;
        }
        catch
        {
            client.Dispose();
            throw;
        }
    }

    private static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

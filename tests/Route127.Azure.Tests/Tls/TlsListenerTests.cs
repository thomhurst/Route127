using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Azure.Messaging.ServiceBus;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Route127.Azure.Tls;
using Route127.Tests.Shared;

namespace Route127.Azure.Tests.Tls;

/// <summary>The listener with TLS, through Kestrel.</summary>
[NotInParallel]
public class TlsListenerTests
{
    private const string ConfigJson =
        """{ "UserConfig": { "Namespaces": [{ "Name": "sbemulatorns", "Queues": [{ "Name": "queue" }] }] } }""";

    // Only stops a broken test from hanging. No assertion depends on its length.
    private static TimeSpan HangLimit => TestWait.Limit;

    private static readonly byte[] SaslHeader = [.. "AMQP"u8, 3, 1, 0, 0];

    // The SDK does not pass its callback to the WebSocket, so the conformance tests cover that transport.
    [Test]
    public async Task Sdk_client_that_accepts_the_certificate_sends_receives_and_completes()
    {
        await using var server = await StartAsync();
        var presented = new List<string>();
        await using var client = CreateClient(server, (_, certificate, _, _) =>
        {
            lock (presented)
            {
                presented.Add(certificate!.GetCertHashString());
            }

            return true;
        });

        await client.CreateSender("queue").SendMessageAsync(new ServiceBusMessage("hello"));
        var receiver = client.CreateReceiver("queue");
        var received = await receiver.ReceiveMessageAsync(HangLimit);
        await receiver.CompleteMessageAsync(received);

        await Assert.That(received.Body.ToString()).IsEqualTo("hello");
        using var expected = await GetCertificateAsync(server);
        await Assert.That(presented.Distinct()).IsEquivalentTo([expected.GetCertHashString()]);
    }

    [Test]
    public async Task Sdk_client_that_rejects_the_certificate_cannot_connect()
    {
        await using var server = await StartAsync();
        await using var client = CreateClient(server, (_, _, _, _) => false);

        await Assert.That(async () => await client.CreateSender("queue").SendMessageAsync(new ServiceBusMessage("hello")))
            .Throws<AuthenticationException>();
    }

    [Test]
    public async Task Health_and_the_management_api_answer_over_https_with_https_links()
    {
        await using var server = await StartAsync();
        using var trusted = await GetCertificateAsync(server);
        using var http = CreateHttpClient(trusted);

        using var health = await http.GetAsync($"https://localhost:{server.TlsPort}/health");
        var queue = await http.GetStringAsync($"https://localhost:{server.TlsPort}/queue?api-version=2021-05");

        await Assert.That(health.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(health.Version).IsEqualTo(HttpVersion.Version11);
        await Assert.That(queue).Contains($"https://localhost:{server.TlsPort}/queue");
    }

    [Test]
    public async Task Websocket_over_tls_reaches_the_amqp_engine()
    {
        await using var server = await StartAsync();
        using var trusted = await GetCertificateAsync(server);
        using var hang = new CancellationTokenSource(HangLimit);
        using var client = new ClientWebSocket();
        client.Options.AddSubProtocol("AMQPWSB10");
        client.Options.RemoteCertificateValidationCallback = (_, certificate, _, _) => certificate!.GetCertHashString() == trusted.GetCertHashString();

        await client.ConnectAsync(new Uri($"wss://localhost:{server.TlsPort}/$servicebus/websocket"), hang.Token);
        await client.SendAsync(SaslHeader, WebSocketMessageType.Binary, endOfMessage: true, hang.Token);
        var answer = new byte[SaslHeader.Length];
        await client.ReceiveAsync(answer, hang.Token);

        await Assert.That(answer.SequenceEqual(SaslHeader)).IsTrue();
    }

    [Test]
    [Arguments(null, null)]
    [Arguments("http/1.1", "http/1.1")]
    [Arguments("h2,http/1.1", "http/1.1")]
    public async Task Only_http_1_1_is_negotiated_and_a_client_can_ask_for_nothing(string? offered, string? expected)
    {
        await using var server = await StartAsync();

        await using var client = await ConnectAsync(server.TlsPort!.Value, new SslClientAuthenticationOptions
        {
            ApplicationProtocols = offered?.Split(',').Select(name => new SslApplicationProtocol(name)).ToList(),
        });

        await Assert.That(client.NegotiatedApplicationProtocol).IsEqualTo(expected is null ? default : new SslApplicationProtocol(expected));
        await ExchangeAmqpHeadersAsync(client);
    }

    /// <summary>RFC 7301, section 3.2, requires this: https://www.rfc-editor.org/rfc/rfc7301#section-3.2</summary>
    [Test]
    [Arguments("h2")]
    [Arguments("amqp")]
    public async Task A_client_that_offers_only_other_protocols_is_refused(string offered)
    {
        await using var server = await StartAsync();

        Exception? refusal = null;
        try
        {
            await using var client = await ConnectAsync(server.TlsPort!.Value, new SslClientAuthenticationOptions
            {
                ApplicationProtocols = [new SslApplicationProtocol(offered)],
            });
            // With TLS 1.3 the client can finish its handshake before it learns that the server refused it.
            await ExchangeAmqpHeadersAsync(client);
        }
        catch (Exception exception) when (exception is AuthenticationException or IOException)
        {
            refusal = exception;
        }

        await Assert.That(refusal).IsNotNull();
    }

    [Test]
    public async Task The_name_that_the_client_asks_for_does_not_matter()
    {
        await using var server = await StartAsync();

        await using var client = await ConnectAsync(server.TlsPort!.Value, new SslClientAuthenticationOptions { TargetHost = "example.servicebus.windows.net" });

        await ExchangeAmqpHeadersAsync(client);
    }

    [Test]
    public async Task Bytes_without_tls_close_the_connection_and_are_logged_only_at_debug_level()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        await using var server = await StartAsync(loggerFactory: loggerFactory);
        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, server.TlsPort!.Value);

        await client.GetStream().WriteAsync(SaslHeader);

        await Assert.That(await ReadToEndAsync(client.GetStream())).IsEqualTo(0);
        var entries = loggerFactory.Entries.Where(entry => entry.Contains("HttpsConnectionMiddleware", StringComparison.Ordinal)).ToList();
        await Assert.That(entries).HasSingleItem();
        await Assert.That(entries[0]).StartsWith("Debug ");
    }

    [Test]
    public async Task Stopping_closes_an_idle_connection_without_a_warning()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        await using var server = await StartAsync(loggerFactory: loggerFactory);
        await using var client = await ConnectAsync(server.TlsPort!.Value, new SslClientAuthenticationOptions());
        await ExchangeAmqpHeadersAsync(client);

        await server.StopAsync(HangLimit);

        // The server had offered its SASL mechanisms.
        await ReadToEndAsync(client);
        await Assert.That(loggerFactory.Entries.Where(entry => entry.StartsWith("Warning", StringComparison.Ordinal))).IsEmpty();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Connection_over_the_limit_is_closed_until_another_ends(bool webSocket)
    {
        using var loggerFactory = new RecordingLoggerFactory();
        // Stands still, so that all refusals are in the same minute.
        await using var server = await StartAsync(loggerFactory: loggerFactory, maxConnections: 1, connectionTime: new FakeTimeProvider());
        using var hang = new CancellationTokenSource(HangLimit);

        // Kestrel stops counting a connection when it becomes a WebSocket, but it still needs the memory.
        await using (var first = await ConnectAsync(server.TlsPort!.Value, new SslClientAuthenticationOptions()))
        {
            if (webSocket)
            {
                await UpgradeAsync(first, hang.Token);
            }
            else
            {
                await ExchangeAmqpHeadersAsync(first);
            }

            for (var i = 0; i < 2; i++)
            {
                await Assert.That(await TryConnectAsync(server)).IsFalse();
            }
        }

        // The server has no event for the end of a connection. Only another connection shows it.
        while (!await TryConnectAsync(server))
        {
            await Task.Delay(20, hang.Token);
        }

        var warnings = loggerFactory.Entries.Where(entry => entry.Contains("there are already 1 connections with TLS", StringComparison.Ordinal));
        await Assert.That(warnings).HasSingleItem();
    }

    [Test]
    public async Task Connections_without_tls_do_not_count_for_the_limit()
    {
        await using var server = await StartAsync(maxConnections: 1);
        await using var first = await ConnectAsync(server.TlsPort!.Value, new SslClientAuthenticationOptions());
        await ExchangeAmqpHeadersAsync(first);

        using var http = new HttpClient();
        using var health = await http.GetAsync($"http://127.0.0.1:{server.AmqpPort}/health");

        await Assert.That(health.StatusCode).IsEqualTo(HttpStatusCode.OK);
    }

    [Test]
    public async Task Refused_connections_do_not_use_up_the_limit()
    {
        var limit = new TlsConnectionLimit(1, new FakeTimeProvider(), NullLogger.Instance);
        var accepted = 0;
        var firstEnds = new TaskCompletionSource();
        var builder = new ConnectionBuilder(EmptyServiceProvider.Instance);
        limit.Use(builder);
        builder.Run(_ => ++accepted == 1 ? firstEnds.Task : Task.CompletedTask);
        var run = builder.Build();
        var first = run(new DefaultConnectionContext());

        // While the server refuses the second connection, the first one ends and a third one arrives.
        await run(new AbortCallbackContext(() =>
        {
            firstEnds.SetResult();
            first.GetAwaiter().GetResult();
            run(new DefaultConnectionContext()).GetAwaiter().GetResult();
        }));

        await Assert.That(accepted).IsEqualTo(2);
    }

    [Test]
    // By default, the heap can use 75% of the memory of a container.
    [Arguments(64, 48, 100)]
    [Arguments(128, 96, 102)]
    [Arguments(256, 192, 512)]
    [Arguments(512, 384, 1331)]
    [Arguments(1024, 768, 2969)]
    [Arguments(2048, 1536, 5000)]
    // Other limits for the heap leave more or less memory.
    [Arguments(512, 128, 4608)]
    [Arguments(512, 448, 512)]
    // No limit for the heap.
    [Arguments(512, 512, 1331)]
    [Arguments(1024 * 1024, 1024 * 1024, 5000)]
    public async Task Default_limit_depends_on_the_memory_outside_the_heap(int memoryMegabytes, int heapMegabytes, int expected)
    {
        await Assert.That(TlsConnectionLimit.GetFitting(memoryMegabytes * 1024L * 1024, heapMegabytes * 1024L * 1024, maximum: 5000))
            .IsEqualTo(expected);
    }

    [Test]
    [Arguments(256, 90)]
    [Arguments(512, 90)]
    [Arguments(512, 80)]
    [Arguments(1024, 97)]
    public async Task Memory_is_calculated_from_the_threshold_of_a_high_load(int megabytes, int percentage)
    {
        var bytes = megabytes * 1024L * 1024;

        await Assert.That(TlsConnectionLimit.GetMemoryBytes(bytes * percentage / 100, percentage)).IsEqualTo(bytes);
    }

    [Test]
    public async Task Without_tls_there_is_no_listener_and_no_certificate()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        await using var server = await TestServer.StartAsync(new EmulatorServerOptions { LoggerFactory = loggerFactory });

        await Assert.That(server.TlsPort).IsNull();
        await Assert.That(await GetCertificateStatusAsync(server)).IsEqualTo(HttpStatusCode.NotFound);

        // The spaces matter: the connection IDs that Kestrel logs are random letters and digits, and can contain "TLS".
        await Assert.That(loggerFactory.Entries.Where(entry => entry.Contains(" TLS ", StringComparison.Ordinal))).IsEmpty();
    }

    [Test]
    public async Task Generated_certificate_is_served_without_its_key_and_its_fingerprint_is_logged_once()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        await using var server = await StartAsync(loggerFactory: loggerFactory);
        using var http = new HttpClient();

        using var response = await http.GetAsync($"http://127.0.0.1:{server.HttpPort}{HttpEndpoints.CertificatePath}");
        var pem = await response.Content.ReadAsStringAsync();

        await Assert.That(response.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(pem).StartsWith("-----BEGIN CERTIFICATE-----").And.DoesNotContain("PRIVATE KEY");
        using var certificate = X509Certificate2.CreateFromPem(pem);
        var fingerprint = certificate.GetCertHashString(HashAlgorithmName.SHA256);
        await Assert.That(loggerFactory.Entries.Count(entry => entry.Contains(fingerprint, StringComparison.Ordinal))).IsEqualTo(1);
    }

    [Test]
    public async Task Certificate_from_a_file_is_presented_with_its_intermediate_but_not_served()
    {
        using var files = new TestCertificates();
        await using var server = await StartAsync(new TlsOptions
        {
            CertificatePath = files.Write("tls.crt", files.ChainPem),
            KeyPath = files.Write("tls.key", files.KeyPem),
        });
        // Trusts only the root.
        using var http = CreateHttpClient(files.Root);

        using var health = await http.GetAsync($"https://localhost:{server.TlsPort}/health");

        await Assert.That(health.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(await GetCertificateStatusAsync(server)).IsEqualTo(HttpStatusCode.NotFound);
    }

    [Test]
    public async Task Start_throws_and_releases_the_other_listeners_when_the_tls_port_is_in_use()
    {
        using var occupied = new TcpListener(IPAddress.Loopback, 0);
        occupied.Start();
        var amqpPort = GetFreePort();

        await Assert.That(async () => await TestServer.StartAsync(new EmulatorServerOptions
        {
            AmqpPort = amqpPort,
            TlsPort = ((IPEndPoint)occupied.LocalEndpoint).Port,
            Tls = new TlsOptions { SelfSigned = true },
        })).Throws<IOException>();

        using var client = new TcpClient();
        await Assert.That(async () => await client.ConnectAsync(IPAddress.Loopback, amqpPort)).Throws<SocketException>();
    }

    [Test]
    public async Task Start_throws_for_an_option_that_cannot_be_used()
    {
        await Assert.That(async () => await StartAsync(new TlsOptions { CertificatePath = "/missing/tls.crt" })).Throws<TlsOptionsException>();
    }

    [Test]
    public async Task A_client_that_starts_no_handshake_is_closed()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions
        {
            Tls = new TlsOptions { SelfSigned = true },
            // Kestrel measures it on the real clock. A pause of the machine only makes the close later.
            TlsHandshakeLimit = TimeSpan.FromMilliseconds(1),
        });
        using var client = new TcpClient();
        await client.ConnectAsync(IPAddress.Loopback, server.TlsPort!.Value);

        await Assert.That(await ReadToEndAsync(client.GetStream())).IsEqualTo(0);
    }

    [Test]
    public async Task The_limit_of_the_handshake_is_10_seconds_and_kestrel_gets_another_one()
    {
        await Assert.That(new EmulatorServerOptions().TlsHandshakeLimit).IsEqualTo(TimeSpan.FromSeconds(10));

        // Kestrel refuses this value, so the exception shows that the option reaches it. No clock is needed for that.
        await Assert.That(async () => await EmulatorServer.StartAsync(new EmulatorServerOptions
        {
            Tls = new TlsOptions { SelfSigned = true },
            TlsHandshakeLimit = TimeSpan.Zero,
        })).Throws<ArgumentOutOfRangeException>();
    }

    /// <summary>
    /// The AMQP engine wakes its read loop with <see cref="PipeReader.CancelPendingRead"/>, which cancels a read of the
    /// <see cref="SslStream"/>. This must not lose or change any byte.
    /// </summary>
    [Test]
    public async Task Cancelled_reads_lose_no_bytes()
    {
        const int Length = 4 * 1024 * 1024;
        using var hang = new CancellationTokenSource(HangLimit);
        using var certificate = (await ServerCertificateLoader.LoadAsync(new TlsOptions { SelfSigned = true }, TimeProvider.System, NullLogger.Instance))!;
        var cancelled = 0;
        var result = new TaskCompletionSource<byte[]>();
        ListenOptions? endpoint = null;
        var builder = WebApplication.CreateEmptyBuilder(new WebApplicationOptions());
        builder.WebHost.UseKestrelCore().ConfigureKestrel(kestrel => kestrel.Listen(IPAddress.Loopback, 0, listener =>
        {
            endpoint = listener;
            listener.UseRoute127Tls(certificate, TestServer.ConnectionLimit);
            listener.Use(_ => async connection =>
            {
                try
                {
                    result.TrySetResult(await HashWithCancelledReadsAsync(connection.Transport.Input, Length, () => Interlocked.Increment(ref cancelled)));
                }
                catch (Exception exception)
                {
                    result.TrySetException(exception);
                }
            });
        }));
        await using var app = builder.Build();
        await app.StartAsync(hang.Token);
        var sent = new byte[Length];
        new Random(1).NextBytes(sent);

        await using var client = await ConnectAsync(endpoint!.IPEndPoint!.Port, new SslClientAuthenticationOptions());
        var random = new Random(2);
        var pieces = 0;
        for (var offset = 0; offset < Length;)
        {
            // Without these stops, all the bytes can arrive before the first cancellation on a busy machine.
            if (pieces++ % 20 == 0)
            {
                var before = Volatile.Read(ref cancelled);
                while (Volatile.Read(ref cancelled) == before && !result.Task.IsCompleted)
                {
                    await Task.Delay(1, hang.Token);
                }
            }

            // Small and large pieces, so that reads wait at every place in a TLS record.
            var count = Math.Min(random.Next(1, 20_000), Length - offset);
            await client.WriteAsync(sent.AsMemory(offset, count), hang.Token);
            offset += count;
        }

        var hash = await result.Task.WaitAsync(hang.Token);
        await Assert.That(hash.SequenceEqual(SHA256.HashData(sent))).IsTrue();
        await Assert.That(Volatile.Read(ref cancelled)).IsGreaterThan(0);
    }

    private static async Task<byte[]> HashWithCancelledReadsAsync(PipeReader input, int length, Action onCancelled)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        using var stop = new CancellationTokenSource();
        var cancelling = Task.Run(async () =>
        {
            while (!stop.IsCancellationRequested)
            {
                input.CancelPendingRead();
                await Task.Yield();
            }
        });
        var received = 0L;

        try
        {
            while (received < length)
            {
                var read = await input.ReadAsync();
                if (read.IsCanceled)
                {
                    onCancelled();
                }

                foreach (var segment in read.Buffer)
                {
                    hash.AppendData(segment.Span);
                }

                received += read.Buffer.Length;
                input.AdvanceTo(read.Buffer.End);
                if (read.IsCompleted)
                {
                    break;
                }
            }
        }
        finally
        {
            await stop.CancelAsync();
            await cancelling;
        }

        return hash.GetHashAndReset();
    }

    private static Task<EmulatorServer> StartAsync(
        TlsOptions? tls = null, RecordingLoggerFactory? loggerFactory = null, int? maxConnections = null, TimeProvider? connectionTime = null) =>
        TestServer.StartAsync(new EmulatorServerOptions
        {
            ConfigJson = ConfigJson,
            Tls = tls ?? new TlsOptions { SelfSigned = true },
            LoggerFactory = loggerFactory,
            MaxTlsConnections = maxConnections,
            ConnectionTime = connectionTime ?? TimeProvider.System,
        });

    /// <summary>Returns whether the server does a handshake, or closes the connection before that.</summary>
    private static async Task<bool> TryConnectAsync(EmulatorServer server)
    {
        try
        {
            await using var client = await ConnectAsync(server.TlsPort!.Value, new SslClientAuthenticationOptions());
            return true;
        }
        catch (Exception exception) when (exception is IOException or SocketException)
        {
            return false;
        }
    }

    /// <summary>A connection that calls back while the server aborts it.</summary>
    private sealed class AbortCallbackContext(Action aborted) : DefaultConnectionContext
    {
        public override void Abort(ConnectionAbortedException abortReason) => aborted();
    }

    private sealed class EmptyServiceProvider : IServiceProvider
    {
        public static readonly EmptyServiceProvider Instance = new();

        public object? GetService(Type serviceType) => null;
    }

    private static async Task UpgradeAsync(SslStream client, CancellationToken cancellationToken)
    {
        await client.WriteAsync(
            """
            GET /$servicebus/websocket HTTP/1.1
            Host: localhost
            Connection: Upgrade
            Upgrade: websocket
            Sec-WebSocket-Version: 13
            Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==
            Sec-WebSocket-Protocol: AMQPWSB10


            """u8.ToArray(),
            cancellationToken);
        var status = new byte["HTTP/1.1 101"u8.Length];
        await client.ReadExactlyAsync(status, cancellationToken);
        await Assert.That(status.AsSpan().SequenceEqual("HTTP/1.1 101"u8)).IsTrue();
    }

    // Without UseDevelopmentEmulator=true, so the client uses TLS. The address keeps it on this machine.
    private static ServiceBusClient CreateClient(EmulatorServer server, RemoteCertificateValidationCallback validate) => new(
        "Endpoint=sb://localhost;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;",
        new ServiceBusClientOptions
        {
            CustomEndpointAddress = new Uri($"sb://localhost:{server.TlsPort}"),
            CertificateValidationCallback = validate,
            RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = HangLimit },
        });

    private static HttpClient CreateHttpClient(X509Certificate2 trusted)
    {
        var policy = new X509ChainPolicy { TrustMode = X509ChainTrustMode.CustomRootTrust, RevocationMode = X509RevocationMode.NoCheck };
        policy.CustomTrustStore.Add(trusted);
        return new HttpClient(new SocketsHttpHandler { SslOptions = new SslClientAuthenticationOptions { CertificateChainPolicy = policy } });
    }

    private static async Task<X509Certificate2> GetCertificateAsync(EmulatorServer server)
    {
        using var http = new HttpClient();
        return X509Certificate2.CreateFromPem(await http.GetStringAsync($"http://127.0.0.1:{server.HttpPort}{HttpEndpoints.CertificatePath}"));
    }

    private static async Task<HttpStatusCode> GetCertificateStatusAsync(EmulatorServer server)
    {
        using var http = new HttpClient();
        using var response = await http.GetAsync($"http://127.0.0.1:{server.HttpPort}{HttpEndpoints.CertificatePath}");
        return response.StatusCode;
    }

    private static async Task<SslStream> ConnectAsync(int port, SslClientAuthenticationOptions options)
    {
        using var hang = new CancellationTokenSource(HangLimit);
        var tcp = new TcpClient();
        try
        {
            await tcp.ConnectAsync(IPAddress.Loopback, port, hang.Token);
            var stream = new SslStream(tcp.GetStream());
            options.TargetHost ??= "localhost";
            options.RemoteCertificateValidationCallback = (_, _, _, _) => true;
            await stream.AuthenticateAsClientAsync(options, hang.Token);
            return stream;
        }
        catch
        {
            tcp.Dispose();
            throw;
        }
    }

    private static async Task ExchangeAmqpHeadersAsync(Stream stream)
    {
        using var hang = new CancellationTokenSource(HangLimit);
        var answer = new byte[SaslHeader.Length];

        await stream.WriteAsync(SaslHeader, hang.Token);
        await stream.ReadExactlyAsync(answer, hang.Token);

        await Assert.That(answer.SequenceEqual(SaslHeader)).IsTrue();
    }

    /// <summary>Returns the number of bytes until the server closed the connection.</summary>
    private static async Task<int> ReadToEndAsync(Stream stream)
    {
        using var hang = new CancellationTokenSource(HangLimit);
        var buffer = new byte[1024];
        var total = 0;
        try
        {
            while (await stream.ReadAsync(buffer, hang.Token) is > 0 and var count)
            {
                total += count;
            }
        }
        catch (IOException)
        {
            // An aborted connection is reset instead of closed.
        }

        return total;
    }

    private static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }
}

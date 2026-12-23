using System.Net;
using System.Net.Sockets;
using System.Text;
using Azure.Messaging.ServiceBus;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Azure.Admin;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Azure.Tests;

/// <summary>The management API over HTTP. The tests of its answers are in Route127.Azure.Admin.Tests.</summary>
public class ManagementApiTests
{
    private const string Queue =
        """<entry xmlns="http://www.w3.org/2005/Atom"><content type="application/xml"><QueueDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" /></content></entry>""";

    // Only stops a broken test from hanging. No assertion depends on its length.
    private static TimeSpan HangLimit => TestWait.Limit;

    [Test]
    public async Task Each_kind_of_response_has_its_headers_and_no_byte_order_mark()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        using var client = CreateClient(server);

        using var created = await PutAsync(client, "/q");
        await AssertResponse(created, HttpStatusCode.Created, "application/atom+xml; type=entry; charset=utf-8", hasETag: false);

        using var read = await client.GetAsync("/q");
        await AssertResponse(read, HttpStatusCode.OK, "application/atom+xml; type=entry; charset=utf-8", hasETag: true);

        using var updated = await PutAsync(client, "/q", ifMatch: true);
        await AssertResponse(updated, HttpStatusCode.OK, "application/atom+xml; type=entry; charset=utf-8", hasETag: true);

        using var list = await client.GetAsync("/$Resources/queues");
        await AssertResponse(list, HttpStatusCode.OK, "application/atom+xml; type=feed; charset=utf-8", hasETag: false);

        using var conflict = await PutAsync(client, "/q");
        await AssertResponse(conflict, HttpStatusCode.Conflict, "application/xml; charset=utf-8", hasETag: false);

        using var missing = await client.GetAsync("/missing");
        await AssertResponse(missing, HttpStatusCode.OK, "application/atom+xml; type=feed; charset=utf-8", hasETag: false);
        await Assert.That(await missing.Content.ReadAsStringAsync()).Contains("Publicly Listed Services");

        using var deleted = await client.DeleteAsync("/q");
        await Assert.That(deleted.StatusCode).IsEqualTo(HttpStatusCode.OK);
        await Assert.That(deleted.Content.Headers.ContentLength).IsEqualTo(0);
        await Assert.That(deleted.Content.Headers.ContentType).IsNull();
        await Assert.That(deleted.Headers.NonValidated["ETag"].ToString()).Matches("^[0-9]{18}$");
    }

    // From the review of #119.
    [Test]
    [Arguments("enrich=True")]
    [Arguments("enrich=False")]
    [Arguments("&unknown=a%20b")]
    public async Task Other_query_parameters_change_nothing_but_the_links(string parameter)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        using var client = CreateClient(server);
        using var created = await PutAsync(client, "/q");

        var expected = await client.GetStringAsync("/q?api-version=2021-05");
        var actual = await client.GetStringAsync($"/q?api-version=2021-05&{parameter}");

        await Assert.That(actual).Contains(parameter.Replace("&", "&amp;", StringComparison.Ordinal));
        await Assert.That(actual.Replace("&amp;" + parameter.Replace("&", "&amp;", StringComparison.Ordinal), "", StringComparison.Ordinal))
            .IsEqualTo(expected);
    }

    [Test]
    public async Task Links_have_the_host_and_port_that_the_client_used()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        using var client = CreateClient(server);
        using var created = await PutAsync(client, "/q");
        client.DefaultRequestHeaders.Host = "bus.example:15300";

        await Assert.That(await client.GetStringAsync("/q")).Contains("<id>http://bus.example:15300/q</id>")
            .And.Contains("href=\"http://bus.example:15300/q\"");
        await Assert.That(await client.GetStringAsync("/$Resources/queues")).Contains("<id>http://bus.example:15300/q");
    }

    [Test]
    public async Task Name_is_decoded_once_from_the_raw_target()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());

        await Assert.That(await ExchangeAsync(server, Put("/a%2Fb"))).StartsWith("HTTP/1.1 201 ");
        await Assert.That(await ExchangeAsync(server, "GET /a/b HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")).Contains(">a/b</title>");
        await Assert.That(await ExchangeAsync(server, Put("/c%252Fd"))).StartsWith("HTTP/1.1 201 ");
        await Assert.That(await ExchangeAsync(server, "GET /c%252Fd HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")).Contains(">c%2Fd</title>");

        await Assert.That(server.Broker.TryGetEntity("a/b", out _)).IsTrue();
        await Assert.That(server.Broker.TryGetEntity("c%2Fd", out _)).IsTrue();
    }

    // A client that uses a proxy sends the whole URL: https://www.rfc-editor.org/rfc/rfc9112#section-3.2.2
    [Test]
    [Arguments("/q?a=http://h/x", "/q?a=http://h/x")]
    [Arguments("http://h:5300/q/r?a=/b", "/q/r?a=/b")]
    [Arguments("https://h/q", "/q")]
    [Arguments("http://h?a=/b", "/?a=/b")]
    [Arguments("http://h", "/")]
    [Arguments("*", "*")]
    public async Task Whole_URL_is_reduced_to_its_path_and_query(string target, string expected) =>
        await Assert.That(ManagementEndpoint.GetOriginForm(target)).IsEqualTo(expected);

    [Test]
    public async Task Whole_URL_as_target_reaches_the_entity()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        await ExchangeAsync(server, Put("/q"));

        await Assert.That(await ExchangeAsync(server, "GET http://h/q HTTP/1.1\r\nHost: h\r\nConnection: close\r\n\r\n")).Contains(">q</title>");
    }

    [Test]
    public async Task Request_without_a_host_gets_links_with_the_port()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        await ExchangeAsync(server, Put("/q"));

        await Assert.That(await ExchangeAsync(server, "GET /q HTTP/1.0\r\n\r\n")).Contains($"<id>http://localhost:{server.HttpPort}/q</id>");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Body_over_the_limit_is_refused_and_the_connection_stays_usable(bool chunked)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        using var client = CreateClient(server);
        // White space behind the entry does not change its meaning.
        var largest = Queue.PadRight(AdminHandler.MaxBodySize);

        using var accepted = await PutAsync(client, "/largest", largest, chunked: chunked);
        using var refused = await PutAsync(client, "/larger", largest + " ", chunked: chunked);
        using var next = await PutAsync(client, "/next");

        await Assert.That(accepted.StatusCode).IsEqualTo(HttpStatusCode.Created);
        await AssertResponse(refused, HttpStatusCode.BadRequest, "application/xml; charset=utf-8", hasETag: false);
        await Assert.That(await refused.Content.ReadAsStringAsync())
            .Contains("SubCode=40000. Bad Request. The body is larger than 1048576 bytes. TrackingId:");
        await Assert.That(next.StatusCode).IsEqualTo(HttpStatusCode.Created);
        await Assert.That(server.Broker.TryGetEntity("larger", out _)).IsFalse();
    }

    [Test]
    public async Task Body_over_the_limit_of_Kestrel_is_refused_in_the_same_way()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());

        var response = await ExchangeAsync(server, "PUT /q HTTP/1.1\r\nHost: h\r\nContent-Length: 100000000\r\n\r\n");

        await Assert.That(response).StartsWith("HTTP/1.1 400 ").And.Contains("The body is larger than 1048576 bytes.");
    }

    [Test]
    [Arguments("/q")]
    [Arguments("/health")]
    [Arguments("*")]
    public async Task Browser_may_call_the_API_from_any_page(string target)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());

        var preflight = await ExchangeAsync(
            server,
            $"OPTIONS {target} HTTP/1.1\r\nHost: h\r\nOrigin: https://tool.example\r\nAccess-Control-Request-Method: PUT\r\n"
            + "Access-Control-Request-Headers: authorization,if-match\r\nConnection: close\r\n\r\n");

        await Assert.That(preflight).StartsWith("HTTP/1.1 204 ")
            .And.Contains("Access-Control-Allow-Origin: *\r\n")
            .And.Contains("Access-Control-Allow-Methods: GET, PUT, DELETE\r\n")
            .And.Contains("Access-Control-Allow-Headers: *, Authorization\r\n");
    }

    [Test]
    public async Task Response_to_a_page_of_another_origin_shows_its_entity_tag()
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        using var client = CreateClient(server);

        using var response = await PutAsync(client, "/q");

        await Assert.That(response.Headers.GetValues("Access-Control-Allow-Origin")).IsEquivalentTo(["*"]);
        await Assert.That(response.Headers.GetValues("Access-Control-Expose-Headers")).IsEquivalentTo(["ETag"]);
    }

    [Test]
    [Arguments("GET", "/.route127", 404)]
    [Arguments("GET", "/.Route127/certificate.pem", 404)]
    [Arguments("PUT", "/.route127/q", 404)]
    [Arguments("GET", "/HEALTH/", 200)]
    [Arguments("PUT", "/health", 400)]
    [Arguments("POST", "/q", 400)]
    [Arguments("HEAD", "/q", 400)]
    public async Task Paths_of_the_server_are_not_entities_and_other_methods_are_refused(string method, string path, int status)
    {
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions());
        using var client = CreateClient(server);
        using var request = new HttpRequestMessage(new HttpMethod(method), path);
        if (method == "PUT")
        {
            request.Content = new StringContent(Queue);
        }

        using var response = await client.SendAsync(request);

        await Assert.That((int)response.StatusCode).IsEqualTo(status);
    }

    [Test]
    public async Task Any_authorization_is_accepted_and_no_secret_is_logged()
    {
        const string Rules =
            """<AuthorizationRules><AuthorizationRule i:type="SharedAccessAuthorizationRule" xmlns:i="http://www.w3.org/2001/XMLSchema-instance"><ClaimType>SharedAccessKey</ClaimType><ClaimValue>None</ClaimValue><Rights><AccessRights>Send</AccessRights></Rights><KeyName>rule</KeyName><PrimaryKey>secret-primary</PrimaryKey><SecondaryKey>secret-secondary</SecondaryKey></AuthorizationRule></AuthorizationRules>""";
        using var loggerFactory = new RecordingLoggerFactory();
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions { LoggerFactory = loggerFactory });
        using var client = CreateClient(server);
        client.DefaultRequestHeaders.TryAddWithoutValidation("ServiceBusSupplementaryAuthorization", "secret-forward");
        client.DefaultRequestHeaders.TryAddWithoutValidation("ServiceBusDlqSupplementaryAuthorization", "secret-dead-letter");

        foreach (var (name, token) in new[] { ("sas", "SharedAccessSignature sr=x&sig=secret-sas"), ("bearer", "Bearer secret-bearer") })
        {
            client.DefaultRequestHeaders.Remove("Authorization");
            client.DefaultRequestHeaders.TryAddWithoutValidation("Authorization", token);
            var description = Queue.Replace(" /></content>", $">{Rules}</QueueDescription></content>", StringComparison.Ordinal);

            using var created = await PutAsync(client, "/" + name, description);
            using var refused = await PutAsync(client, "/" + name, description);
            using var invalid = await PutAsync(client, "/" + name, description[..^30]);

            await Assert.That(created.StatusCode).IsEqualTo(HttpStatusCode.Created);
            await Assert.That(refused.StatusCode).IsEqualTo(HttpStatusCode.Conflict);
            await Assert.That(invalid.StatusCode).IsEqualTo(HttpStatusCode.BadRequest);
            await Assert.That(await client.GetStringAsync("/" + name)).Contains("<PrimaryKey>secret-primary</PrimaryKey>");
        }

        await server.StopAsync(HangLimit);

        await Assert.That(loggerFactory.Entries).IsNotEmpty();
        await Assert.That(loggerFactory.Entries.Where(entry => entry.Contains("secret", StringComparison.Ordinal))).IsEmpty();
    }

    // The fake stores a description without values, and writing it fails after the first part of the entry.
    [Test]
    public async Task Defect_gives_a_complete_error_and_is_logged()
    {
        using var loggerFactory = new RecordingLoggerFactory();
        var endpoint = new ManagementEndpoint(
            new AdminHandler(new FakeNamespaceManager(), "example", TimeProvider.System), new FakeTimeProvider(),
            loggerFactory.CreateLogger<ManagementEndpoint>());
        using var output = new MemoryStream();
        var context = new DefaultHttpContext
        {
            Request = { Method = "PUT", Scheme = "http", Host = new HostString("h"), Body = new MemoryStream(Encoding.UTF8.GetBytes(Queue)) },
            Response = { Body = output },
        };
        context.Features.GetRequiredFeature<IHttpRequestFeature>().RawTarget = "/q?sig=secret";
        context.Connection.Id = "c1";

        await endpoint.HandleAsync(context);

        var body = Encoding.UTF8.GetString(output.ToArray());
        await Assert.That(context.Response.StatusCode).IsEqualTo(500);
        await Assert.That(context.Response.ContentLength).IsEqualTo(output.Length);
        await Assert.That(body).StartsWith("<Error><Code>500</Code><Detail>SubCode=50000. Internal Server Error. TrackingId:");
        var entries = loggerFactory.Entries.ToArray();
        await Assert.That(entries.Length).IsEqualTo(2);
        await Assert.That(entries[0]).StartsWith($"Error Route127.Azure.ManagementEndpoint Connection c1: the management API failed to answer PUT /q. System.ArgumentException");
        await Assert.That(entries[1]).IsEqualTo($"Debug Route127.Azure.ManagementEndpoint Connection c1: the management API answered PUT /q with status 500 after 0 ms.");
    }

    [Test]
    public async Task Queue_can_be_used_over_AMQP_as_soon_as_it_is_created()
    {
        using var hang = new CancellationTokenSource(HangLimit);
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions(), hang.Token);
        using var client = CreateClient(server);
        await using var bus = new ServiceBusClient(
            $"Endpoint=sb://127.0.0.1:{server.AmqpPort};SharedAccessKeyName=k;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;");

        using var created = await PutAsync(client, "/q");
        await bus.CreateSender("q").SendMessageAsync(new ServiceBusMessage("body"), hang.Token);

        await Assert.That(await client.GetStringAsync("/q", hang.Token)).Contains("<MessageCount>1</MessageCount>");
        var message = await bus.CreateReceiver("q").ReceiveMessageAsync(cancellationToken: hang.Token);
        await Assert.That(message.Body.ToString()).IsEqualTo("body");
    }

    private static HttpClient CreateClient(EmulatorServer server) => new()
    {
        BaseAddress = new Uri($"http://127.0.0.1:{server.HttpPort}"),
        Timeout = HangLimit,
    };

    private static async Task<HttpResponseMessage> PutAsync(
        HttpClient client, string path, string body = Queue, bool ifMatch = false, bool chunked = false)
    {
        using var request = new HttpRequestMessage(HttpMethod.Put, path) { Content = new StringContent(body) };
        request.Headers.TransferEncodingChunked = chunked;
        if (ifMatch)
        {
            request.Headers.TryAddWithoutValidation("If-Match", "*");
        }

        return await client.SendAsync(request);
    }

    private static string Put(string target) =>
        $"PUT {target} HTTP/1.1\r\nHost: h\r\nConnection: close\r\nContent-Length: {Queue.Length}\r\n\r\n{Queue}";

    /// <summary>Sends bytes that <see cref="HttpClient"/> would change or refuse, and reads until the server closes the connection.</summary>
    private static async Task<string> ExchangeAsync(EmulatorServer server, string request)
    {
        using var hang = new CancellationTokenSource(HangLimit);
        using var client = new TcpClient(AddressFamily.InterNetwork);
        await client.ConnectAsync(IPAddress.Loopback, server.HttpPort, hang.Token);
        await client.GetStream().WriteAsync(Encoding.ASCII.GetBytes(request), hang.Token);
        using var reader = new StreamReader(client.GetStream());

        return await reader.ReadToEndAsync(hang.Token);
    }

    private static async Task AssertResponse(HttpResponseMessage response, HttpStatusCode status, string contentType, bool hasETag)
    {
        var body = await response.Content.ReadAsByteArrayAsync();

        await Assert.That(response.StatusCode).IsEqualTo(status);
        await Assert.That(response.Content.Headers.NonValidated["Content-Type"].ToString()).IsEqualTo(contentType);
        await Assert.That(response.Content.Headers.ContentLength).IsEqualTo(body.Length);
        await Assert.That(body[0]).IsEqualTo((byte)'<');
        await Assert.That(response.Headers.NonValidated.Contains("ETag")).IsEqualTo(hasETag);
        if (hasETag)
        {
            // The service sends it without quotes.
            await Assert.That(response.Headers.NonValidated["ETag"].ToString()).Matches("^[0-9]{18}$");
        }
    }
}

// Adapted from Azure/azure-sdk-for-net at 49790d3ee99e4327abe31819607cb6e2b62c3093
//   sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs
//   (ClientCanConnectWhenCustomValidationAcceptsTheCertificate, ClientCannotConnectWhenCustomValidationAcceptsTheCertificate)
// Copyright (c) Microsoft Corporation. Licensed under the MIT License.

using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Azure.Core.Pipeline;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;
using Route127.Azure.Conformance.Harness;
using Route127.Azure.Conformance.Messaging;
using Route127.Azure.Tests.Tls;

namespace Route127.Azure.Conformance.Configuration;

/// <summary>The port for TLS. <c>tests/interop/tls</c> has the tests with secure WebSockets and other SDKs.</summary>
[Category("Container")]
public sealed class TlsTests
{
    public enum Source
    {
        SelfSigned,
        PemPair,
        Pfx,
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs#L162
    [Test]
    [Arguments(Source.SelfSigned)]
    [Arguments(Source.PemPair)]
    [Arguments(Source.Pfx)]
    public async Task Client_that_accepts_the_certificate_uses_messaging_and_administration(Source source, CancellationToken ct)
    {
        using var certificates = new TestCertificates();
        await using var container = await Route127Container.StartAsync(CreateOptions(source, certificates), ct);
        using var http = new HttpClient();
        using var trusted = source == Source.SelfSigned
            ? X509Certificate2.CreateFromPem(await http.GetStringAsync(new Uri(container.HttpBaseAddress, "/.route127/certificate.pem"), ct))
            : X509CertificateLoader.LoadCertificate(certificates.Root.RawData);
        var expected = (source == Source.SelfSigned ? trusted : certificates.Server).GetCertHashString();
        await using var client = CreateClient(container, (_, certificate, _, _) => certificate!.GetCertHashString() == expected);
        // Trusts only the root, so this also shows that the server sends the intermediate.
        using var secureHttp = new HttpClient(new SocketsHttpHandler
        {
            SslOptions = new SslClientAuthenticationOptions { CertificateChainPolicy = CreatePolicy(trusted) },
        });
        var administration = new ServiceBusAdministrationClient(
            CreateConnectionString(container), new ServiceBusAdministrationClientOptions { Transport = new HttpClientTransport(secureHttp) });

        await administration.CreateQueueAsync("tls", ct);
        await client.CreateSender("tls").SendMessageAsync(new ServiceBusMessage("hello"), ct);
        var receiver = client.CreateReceiver("tls");
        var received = await receiver.ReceiveManyAsync(1, ct);
        await receiver.CompleteMessageAsync(received[0], ct);

        await Assert.That(received[0].Body.ToString()).IsEqualTo("hello");
        QueueRuntimeProperties queue = await administration.GetQueueRuntimePropertiesAsync("tls", ct);
        await Assert.That(queue.TotalMessageCount).IsEqualTo(0);
    }

    // https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/tests/Client/ServiceBusClientLiveTests.cs#L197
    [Test]
    public async Task Client_that_rejects_the_certificate_cannot_connect(CancellationToken ct)
    {
        using var certificates = new TestCertificates();
        await using var container = await Route127Container.StartAsync(CreateOptions(Source.SelfSigned, certificates), ct);
        await using var client = CreateClient(container, (_, _, _, _) => false);

        await Assert.That(async () => await client.CreateSender("queue.1").SendMessageAsync(new ServiceBusMessage("hello"), ct))
            .Throws<AuthenticationException>();
    }

    private static Route127ContainerOptions CreateOptions(Source source, TestCertificates certificates)
    {
        (Dictionary<string, string> environment, Dictionary<string, byte[]> files) = source switch
        {
            Source.PemPair => (
                new Dictionary<string, string> { ["ROUTE127_TLS_CERT_PATH"] = "/tls/tls.crt", ["ROUTE127_TLS_KEY_PATH"] = "/tls/tls.key" },
                new Dictionary<string, byte[]>
                {
                    ["/tls/tls.crt"] = Encoding.UTF8.GetBytes(certificates.ChainPem),
                    ["/tls/tls.key"] = Encoding.UTF8.GetBytes(certificates.KeyPem),
                }),
            Source.Pfx => (
                new Dictionary<string, string> { ["ROUTE127_TLS_CERT_PATH"] = "/tls/tls.pfx", ["ROUTE127_TLS_CERT_PASSWORD"] = TestCertificates.Password },
                new Dictionary<string, byte[]> { ["/tls/tls.pfx"] = certificates.CreatePfx(TestCertificates.Password) }),
            _ => (new Dictionary<string, string> { ["ROUTE127_TLS_SELF_SIGNED"] = "true" }, []),
        };
        return new Route127ContainerOptions { PublishTlsPort = true, Environment = environment, Files = files };
    }

    private static ServiceBusClient CreateClient(Route127Container container, RemoteCertificateValidationCallback validate) => new(
        CreateConnectionString(container),
        new ServiceBusClientOptions
        {
            // The client ignores the port of the connection string.
            CustomEndpointAddress = new Uri($"sb://{container.TlsEndPoint.Host}:{container.TlsEndPoint.Port}"),
            CertificateValidationCallback = validate,
            RetryOptions = new ServiceBusRetryOptions { TryTimeout = TimeSpan.FromSeconds(15), MaxRetries = 0 },
        });

    // Without UseDevelopmentEmulator=true, so that the clients use TLS. The host is always that of the container.
    private static string CreateConnectionString(Route127Container container) =>
        $"Endpoint=sb://{container.TlsEndPoint.Host}:{container.TlsEndPoint.Port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE";

    private static X509ChainPolicy CreatePolicy(X509Certificate2 trusted)
    {
        var policy = new X509ChainPolicy { TrustMode = X509ChainTrustMode.CustomRootTrust, RevocationMode = X509RevocationMode.NoCheck };
        policy.CustomTrustStore.Add(trusted);
        return policy;
    }
}

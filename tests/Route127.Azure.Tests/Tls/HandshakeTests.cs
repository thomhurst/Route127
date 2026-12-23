using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Azure.Tls;

namespace Route127.Azure.Tests.Tls;

public class HandshakeTests
{
    private static readonly TimeSpan TimeLimit = TimeSpan.FromSeconds(30);

    public enum Source
    {
        PemPair,
        PemFile,
        EncryptedPemKey,
        Pfx,
        PfxWithPassword,
        SelfSigned,
    }

    /// <summary>The client trusts only the root, so this also shows that the server sends the intermediate.</summary>
    [Test]
    [MatrixDataSource]
    public async Task A_client_that_checks_the_certificate_connects(
        [Matrix] Source source,
        [Matrix(false, true)] bool rsa,
        [Matrix(SslProtocols.Tls12, SslProtocols.Tls13)] SslProtocols protocol)
    {
        Skip.When(protocol == SslProtocols.Tls13 && !ServerSupportsTls13(), "This operating system has no TLS 1.3 server.");
        Skip.When(source == Source.SelfSigned && rsa, "A generated certificate is always ECDSA.");

        using var files = new TestCertificates(rsa);
        using var loaded = (await ServerCertificateLoader.LoadAsync(CreateOptions(source, files), TimeProvider.System, NullLogger.Instance))!;
        // What clients of a generated certificate get from the server.
        using var generated = X509Certificate2.CreateFromPem(loaded.ExportPublicPem());

        var result = await ConnectAsync(loaded, source == Source.SelfSigned ? generated : files.Root, protocol);

        await Assert.That(result.Protocol).IsEqualTo(protocol);
        await Assert.That(result.Received).IsEqualTo((byte)42);
    }

    private static TlsOptions CreateOptions(Source source, TestCertificates files) => source switch
    {
        Source.PemPair => new() { CertificatePath = files.Write("tls.crt", files.ChainPem), KeyPath = files.Write("tls.key", files.KeyPem) },
        Source.PemFile => new() { CertificatePath = files.Write("tls.pem", files.ChainPem + files.KeyPem) },
        Source.EncryptedPemKey => new()
        {
            CertificatePath = files.Write("tls.crt", files.ChainPem),
            KeyPath = files.Write("tls.key", files.EncryptedKeyPem),
            Password = TestCertificates.Password,
        },
        Source.Pfx => new() { CertificatePath = files.Write("tls.pfx", files.CreatePfx(null)) },
        Source.PfxWithPassword => new() { CertificatePath = files.Write("tls.pfx", files.CreatePfx(TestCertificates.Password)), Password = TestCertificates.Password },
        _ => new() { SelfSigned = true },
    };

    private static async Task<(SslProtocols Protocol, byte Received)> ConnectAsync(ServerCertificate certificate, X509Certificate2 trusted, SslProtocols protocol)
    {
        using var timeout = new CancellationTokenSource(TimeLimit);
        var (clientEnd, serverEnd) = InMemoryStream.CreatePair(0, 0);
        await using var client = new SslStream(clientEnd);
        await using var server = new SslStream(serverEnd);

        var policy = new X509ChainPolicy { TrustMode = X509ChainTrustMode.CustomRootTrust, RevocationMode = X509RevocationMode.NoCheck };
        policy.CustomTrustStore.Add(trusted);

        var accepting = server.AuthenticateAsServerAsync(
            new SslServerAuthenticationOptions
            {
                // Kestrel creates the same context from its ServerCertificate and ServerCertificateChain options.
                ServerCertificateContext = SslStreamCertificateContext.Create(certificate.Certificate, certificate.Intermediates, offline: true),
                EnabledSslProtocols = protocol,
            },
            timeout.Token);
        // Fails when the client does not accept the certificate, because there is no validation callback.
        var connecting = client.AuthenticateAsClientAsync(
            new SslClientAuthenticationOptions { TargetHost = "localhost", CertificateChainPolicy = policy, EnabledSslProtocols = protocol }, timeout.Token);
        await Task.WhenAll(accepting, connecting);

        await server.WriteAsync(new byte[] { 42 }, timeout.Token);
        var received = new byte[1];
        await client.ReadExactlyAsync(received, timeout.Token);
        return (server.SslProtocol, received[0]);
    }

    // SslStream cannot accept TLS 1.3 on macOS. Windows can since build 20348:
    // https://learn.microsoft.com/windows/win32/secauthn/protocols-in-tls-ssl--schannel-ssp-
    private static bool ServerSupportsTls13() =>
        !OperatingSystem.IsMacOS() && (!OperatingSystem.IsWindows() || OperatingSystem.IsWindowsVersionAtLeast(10, 0, 20348));
}

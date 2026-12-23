using System.Net.Security;
using System.Runtime.Versioning;
using System.Security.Authentication;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Azure.Tls;
using Route127.Tests.Shared;

namespace Route127.Azure.Tests.Tls;

public class HandshakeTests
{
    private const string GeneratedIsEcdsa = "A generated certificate is always ECDSA.";

    private static TimeSpan TimeLimit => TestWait.Limit;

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
        Skip.When(source == Source.SelfSigned && rsa, GeneratedIsEcdsa);

        using var files = new TestCertificates(rsa);
        using var loaded = (await ServerCertificateLoader.LoadAsync(CreateOptions(source, files), TimeProvider.System, NullLogger.Instance))!;
        // What clients of a generated certificate get from the server.
        using var generated = X509Certificate2.CreateFromPem(loaded.ExportPublicPem());

        var result = await ConnectAsync(loaded, source == Source.SelfSigned ? generated : files.Root, protocol);

        await Assert.That(result.Protocol).IsEqualTo(protocol);
        await Assert.That(result.Received).IsEqualTo((byte)42);
    }

    /// <summary>
    /// Only Windows needs a key store for TLS. The handshake comes first, because the key must also go after it was used.
    /// The tests of .NET check the same for a certificate alone:
    /// https://github.com/dotnet/runtime/blob/release/10.0/src/libraries/System.Security.Cryptography/tests/X509Certificates/X509FilesystemTests.Windows.cs
    /// </summary>
    [Test]
    [MatrixDataSource]
    public async Task Disposing_the_certificate_removes_its_key_from_the_Windows_key_store([Matrix] Source source, [Matrix(false, true)] bool rsa)
    {
        if (!OperatingSystem.IsWindows())
        {
            Skip.Test("Only Windows puts the key in this key store.");
            return;
        }

        Skip.When(source == Source.SelfSigned && rsa, GeneratedIsEcdsa);

        using var files = new TestCertificates(rsa);
        using var loaded = (await ServerCertificateLoader.LoadAsync(CreateOptions(source, files), TimeProvider.System, NullLogger.Instance))!;
        using var publicCopy = X509Certificate2.CreateFromPem(loaded.ExportPublicPem());
        var key = FindStoredKey(loaded.Certificate);
        await ConnectAsync(loaded, source == Source.SelfSigned ? publicCopy : files.Root, SslProtocols.Tls12);
        // Without this, a wrong name would look like a key that was removed.
        await Assert.That(CngKey.Exists(key.Name, key.Provider, key.Options)).IsTrue();

        loaded.Dispose();

        await Assert.That(CngKey.Exists(key.Name, key.Provider, key.Options)).IsFalse();
    }

    [SupportedOSPlatform("windows")]
    private static (string Name, CngProvider Provider, CngKeyOpenOptions Options) FindStoredKey(X509Certificate2 certificate)
    {
        using AsymmetricAlgorithm? privateKey = (AsymmetricAlgorithm?)certificate.GetRSAPrivateKey() ?? certificate.GetECDsaPrivateKey();
        // .NET opens the key through CNG first, also when an older provider stores it, so RSA is not RSACryptoServiceProvider here:
        // https://github.com/dotnet/runtime/blob/release/10.0/src/libraries/Common/src/System/Security/Cryptography/X509Certificates/CertificateHelpers.Windows.cs
        var key = privateKey switch
        {
            RSACng rsa => rsa.Key,
            ECDsaCng ecdsa => ecdsa.Key,
            _ => throw new InvalidOperationException($"The key is a {privateKey?.GetType().Name ?? "missing key"}, not a CNG key."),
        };

        return (
            key.KeyName ?? throw new InvalidOperationException("The key is only in memory."),
            key.Provider!,
            key.IsMachineKey ? CngKeyOpenOptions.MachineKey : CngKeyOpenOptions.None);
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
                ServerCertificateContext = certificate.CreateContext(),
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

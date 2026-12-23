using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Azure.Tls;

namespace Route127.Azure.Tests.Tls;

public class ServerCertificateLoaderTests
{
    private readonly RecordingLoggerFactory _log = new();

    [Test]
    public async Task Without_options_there_is_no_certificate()
    {
        await Assert.That(await LoadAsync(new TlsOptions())).IsNull();
        // Docker Compose can pass an empty text for an unset variable.
        await Assert.That(await LoadAsync(new TlsOptions { CertificatePath = "", KeyPath = "", Password = "" })).IsNull();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Reads_a_PEM_pair(bool rsa)
    {
        using var files = new TestCertificates(rsa);

        using var loaded = await LoadAsync(new TlsOptions
        {
            CertificatePath = files.Write("tls.crt", files.CertificatePem),
            KeyPath = files.Write("tls.key", files.KeyPem),
        });

        await AssertServerCertificateAsync(loaded, files, intermediates: 0);
        await Assert.That(_log.Entries).IsEmpty();
    }

    [Test]
    public async Task Reads_the_older_key_formats()
    {
        using var ecdsa = new TestCertificates();
        using var rsa = new TestCertificates(rsa: true);
        // The output of 'openssl ecparam -genkey' starts with the parameters.
        var parameters = PemEncoding.WriteString("EC PARAMETERS", [0x06, 0x08, 0x2A, 0x86, 0x48, 0xCE, 0x3D, 0x03, 0x01, 0x07]);
        var ecdsaKey = parameters + "\n" + ((ECDsa)ecdsa.Key).ExportECPrivateKeyPem();
        var rsaKey = ((RSA)rsa.Key).ExportRSAPrivateKeyPem();

        using var fromEcdsa = await LoadAsync(new TlsOptions { CertificatePath = ecdsa.Write("tls.pem", ecdsa.CertificatePem + ecdsaKey) });
        using var fromRsa = await LoadAsync(new TlsOptions { CertificatePath = rsa.Write("tls.pem", rsa.CertificatePem + rsaKey) });

        await AssertServerCertificateAsync(fromEcdsa, ecdsa, intermediates: 0);
        await AssertServerCertificateAsync(fromRsa, rsa, intermediates: 0);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Reads_one_PEM_file_with_the_key_in_any_place(bool keyFirst)
    {
        using var files = new TestCertificates();
        var text = keyFirst ? files.KeyPem + files.ChainPem : files.ChainPem + files.KeyPem;

        using var loaded = await LoadAsync(new TlsOptions { CertificatePath = files.Write("tls.pem", text) });

        await AssertServerCertificateAsync(loaded, files, intermediates: 1);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Reads_an_encrypted_PEM_key(bool rsa)
    {
        using var files = new TestCertificates(rsa);

        using var loaded = await LoadAsync(new TlsOptions
        {
            CertificatePath = files.Write("tls.crt", files.ChainPem),
            KeyPath = files.Write("tls.key", files.EncryptedKeyPem),
            Password = TestCertificates.Password,
        });

        await AssertServerCertificateAsync(loaded, files, intermediates: 1);
    }

    [Test]
    [Arguments(false, null)]
    [Arguments(false, TestCertificates.Password)]
    [Arguments(true, null)]
    [Arguments(true, TestCertificates.Password)]
    public async Task Reads_a_PFX_file(bool rsa, string? password)
    {
        using var files = new TestCertificates(rsa);

        using var loaded = await LoadAsync(new TlsOptions { CertificatePath = files.Write("tls.pfx", files.CreatePfx(password)), Password = password });

        await AssertServerCertificateAsync(loaded, files, intermediates: 1);
    }

    [Test]
    public async Task An_expired_certificate_loads_with_a_warning()
    {
        using var files = new TestCertificates();
        var path = files.Write("tls.pem", files.CertificatePem + files.KeyPem);

        using var loaded = await LoadAsync(new TlsOptions { CertificatePath = path }, TestCertificates.Now.AddYears(1).AddSeconds(1));

        await AssertServerCertificateAsync(loaded, files, intermediates: 0);
        await Assert.That(_log.Entries.Single()).StartsWith("Warning ").And.Contains(path).And.Contains("expired at");
    }

    [Test]
    public async Task A_certificate_for_later_loads_with_a_warning()
    {
        using var files = new TestCertificates();
        var path = files.Write("tls.pem", files.CertificatePem + files.KeyPem);

        using var loaded = await LoadAsync(new TlsOptions { CertificatePath = path }, TestCertificates.Now.AddYears(-1).AddSeconds(-1));

        await Assert.That(_log.Entries.Single()).StartsWith("Warning ").And.Contains(path).And.Contains("not valid before");
    }

    [Test]
    public async Task Options_that_would_have_no_effect_are_refused()
    {
        await AssertRefusedAsync(new TlsOptions { SelfSigned = true, CertificatePath = "tls.pem" }, TlsOption.SelfSigned, "together with a certificate file");
        await AssertRefusedAsync(new TlsOptions { KeyPath = "tls.key" }, TlsOption.KeyPath, "needs a certificate file");
        await AssertRefusedAsync(new TlsOptions { SelfSigned = true, Password = "x" }, TlsOption.Password, "needs a certificate file");
        await AssertRefusedAsync(new TlsOptions { SelfSignedHosts = ["example.com"] }, TlsOption.SelfSignedHosts, "need a self-signed certificate");
    }

    [Test]
    public async Task A_file_that_cannot_be_read_is_refused()
    {
        using var files = new TestCertificates();
        var certificate = files.Write("tls.crt", files.CertificatePem);
        var missing = Path.Combine(files.DirectoryPath, "missing");

        await AssertRefusedAsync(new TlsOptions { CertificatePath = missing }, TlsOption.CertificatePath, $"{missing} cannot be read. The file does not exist.");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = certificate, KeyPath = missing }, TlsOption.KeyPath, $"{missing} cannot be read. The file does not exist.");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = files.DirectoryPath }, TlsOption.CertificatePath, "It is a directory.");
    }

    [Test]
    public async Task A_path_that_is_not_valid_is_refused()
    {
        using var files = new TestCertificates();
        var certificate = files.Write("tls.crt", files.CertificatePem);

        await AssertRefusedAsync(new TlsOptions { CertificatePath = "a\0b" }, TlsOption.CertificatePath, "The path is not valid.");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = certificate, KeyPath = "a\0b" }, TlsOption.KeyPath, "The path is not valid.");
    }

    [Test]
    public async Task An_error_has_one_line_when_the_path_has_more()
    {
        using var files = new TestCertificates();
        var missing = Path.Combine(files.DirectoryPath, "first\nsecond");

        // Without the cause, because Windows says that the name is not valid.
        await AssertRefusedAsync(new TlsOptions { CertificatePath = missing }, TlsOption.CertificatePath, "first second cannot be read. ");
    }

    [Test]
    public async Task A_file_without_permission_is_refused()
    {
        using var files = new TestCertificates();
        var certificate = files.Write("tls.crt", files.CertificatePem);
        var key = files.Write("tls.key", files.KeyPem);
        if (OperatingSystem.IsWindows())
        {
            Skip.Test("Windows has no file modes.");
        }
        else
        {
            File.SetUnixFileMode(key, UnixFileMode.None);
        }

        Skip.When(Environment.IsPrivilegedProcess, "The administrator can read every file.");

        await AssertRefusedAsync(new TlsOptions { CertificatePath = certificate, KeyPath = key }, TlsOption.KeyPath, "not allowed to read it");
    }

    [Test]
    public async Task A_file_without_a_usable_certificate_is_refused()
    {
        using var files = new TestCertificates();
        var damaged = PemEncoding.WriteString("CERTIFICATE", [1, 2, 3]);

        await AssertRefusedAsync(new TlsOptions { CertificatePath = files.Write("empty", "") }, TlsOption.CertificatePath, "neither a PEM file nor a valid PFX file");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = files.Write("text", "hello") }, TlsOption.CertificatePath, "neither a PEM file nor a valid PFX file");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = files.Write("der", files.Server.RawData) }, TlsOption.CertificatePath, "neither a PEM file nor a valid PFX file");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = files.Write("key", files.KeyPem) }, TlsOption.CertificatePath, "has no certificate");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = files.Write("damaged", damaged) }, TlsOption.CertificatePath, "has a certificate that is not valid");
    }

    [Test]
    public async Task A_certificate_for_another_usage_is_refused()
    {
        // Client authentication
        using var files = new TestCertificates(usage: "1.3.6.1.5.5.7.3.2");

        await AssertRefusedAsync(new TlsOptions { CertificatePath = files.Write("tls.pem", files.CertificatePem + files.KeyPem) }, TlsOption.CertificatePath, "not for server authentication");
    }

    [Test]
    public async Task A_certificate_without_a_usage_loads()
    {
        using var files = new TestCertificates(usage: null);

        using var loaded = await LoadAsync(new TlsOptions { CertificatePath = files.Write("tls.pem", files.CertificatePem + files.KeyPem) });

        await AssertServerCertificateAsync(loaded, files, intermediates: 0);
    }

    [Test]
    public async Task A_missing_key_is_refused()
    {
        using var files = new TestCertificates();
        var certificate = files.Write("tls.crt", files.CertificatePem);

        await AssertRefusedAsync(new TlsOptions { CertificatePath = certificate }, TlsOption.CertificatePath, "has no private key");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = certificate, KeyPath = certificate }, TlsOption.KeyPath, "has no private key");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = files.Write("tls.pfx", files.CreatePfx(null, withKey: false)) }, TlsOption.CertificatePath, "no certificate with a private key");
    }

    [Test]
    public async Task A_damaged_or_old_key_is_refused()
    {
        using var files = new TestCertificates();
        var certificate = files.Write("tls.crt", files.CertificatePem);
        var damaged = files.Write("damaged", PemEncoding.WriteString("PRIVATE KEY", [1, 2, 3]));
        var old = files.Write("old", "-----BEGIN RSA PRIVATE KEY-----\nProc-Type: 4,ENCRYPTED\nDEK-Info: AES-128-CBC,00\n\nAAAA\n-----END RSA PRIVATE KEY-----\n");

        await AssertRefusedAsync(new TlsOptions { CertificatePath = certificate, KeyPath = damaged }, TlsOption.KeyPath, "is damaged");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = certificate, KeyPath = old }, TlsOption.KeyPath, "openssl pkcs8 -topk8");
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task A_key_of_another_certificate_is_refused(bool otherIsRsa)
    {
        using var files = new TestCertificates();
        using var other = new TestCertificates(otherIsRsa);
        var certificate = files.Write("tls.crt", files.CertificatePem);

        await AssertRefusedAsync(new TlsOptions { CertificatePath = certificate, KeyPath = files.Write("a", other.KeyPem) }, TlsOption.KeyPath, "does not belong to");
        await AssertRefusedAsync(
            new TlsOptions { CertificatePath = certificate, KeyPath = files.Write("b", other.EncryptedKeyPem), Password = TestCertificates.Password }, TlsOption.KeyPath, "does not belong to");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = files.Write("c", files.CertificatePem + other.KeyPem) }, TlsOption.CertificatePath, "does not belong to");
    }

    /// <summary>Stands in for a Windows key store that is not available, which a test cannot arrange.</summary>
    [Test]
    public async Task A_key_that_the_operating_system_cannot_use_is_refused()
    {
        using var files = new TestCertificates(rsa: true);
        using var certificate = X509Certificate2.CreateFromPem(files.CertificatePem);
        using var key = new UnusableKey();

        var exception = (await Assert.That(() => certificate.WithServerKey(key, TlsOption.KeyPath, "The private key in tls.key")).Throws<TlsOptionsException>())!;

        await Assert.That(exception.Option).IsEqualTo(TlsOption.KeyPath);
        await Assert.That(exception.Reason).StartsWith("The private key in tls.key cannot be used for TLS.");
        await Assert.That(exception.InnerException).IsTypeOf<CryptographicException>();
    }

    [Test]
    public async Task A_PFX_file_with_the_key_of_another_certificate_is_refused()
    {
        using var files = new TestCertificates();
        using var other = new TestCertificates();

        await AssertRefusedAsync(new TlsOptions { CertificatePath = files.Write("tls.pfx", files.CreatePfx(null, other.Key)) }, TlsOption.CertificatePath, "private key");
    }

    [Test]
    public async Task A_wrong_or_missing_password_is_refused()
    {
        using var files = new TestCertificates();
        var pem = files.Write("tls.pem", files.CertificatePem + files.EncryptedKeyPem);
        var pfx = files.Write("tls.pfx", files.CreatePfx(TestCertificates.Password));

        await AssertRefusedAsync(new TlsOptions { CertificatePath = pem, Password = "hunter2" }, TlsOption.Password, "password is wrong");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = pem }, TlsOption.Password, "no password is set");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = pfx, Password = "hunter2" }, TlsOption.Password, "is wrong");
        await AssertRefusedAsync(new TlsOptions { CertificatePath = pfx }, TlsOption.Password, "none is set");
    }

    [Test]
    public async Task A_PFX_file_has_no_separate_key()
    {
        using var files = new TestCertificates();

        await AssertRefusedAsync(
            new TlsOptions { CertificatePath = files.Write("tls.pfx", files.CreatePfx(null)), KeyPath = files.Write("tls.key", files.KeyPem) }, TlsOption.KeyPath, "PFX file has its own key");
    }

    private async Task<ServerCertificate?> LoadAsync(TlsOptions options, DateTimeOffset? now = null) =>
        await ServerCertificateLoader.LoadAsync(options, new FakeTimeProvider(now ?? TestCertificates.Now), _log.CreateLogger("Tls"));

    private static async Task AssertServerCertificateAsync(ServerCertificate? loaded, TestCertificates files, int intermediates)
    {
        await Assert.That(loaded!.Certificate.HasPrivateKey).IsTrue();
        await Assert.That(loaded.Certificate.Thumbprint).IsEqualTo(files.Server.Thumbprint);
        await Assert.That(loaded.Intermediates.Count).IsEqualTo(intermediates);
        await Assert.That(loaded.Intermediates.All(certificate => certificate.Subject == files.IntermediateSubject)).IsTrue();
    }

    private async Task AssertRefusedAsync(TlsOptions options, TlsOption option, string reason)
    {
        var exception = (await Assert.That(async () => await LoadAsync(options)).Throws<TlsOptionsException>())!;

        await Assert.That(exception.Option).IsEqualTo(option);
        await Assert.That(exception.Reason).Contains(reason);
        await Assert.That(exception.Message).Contains(option.ToString()).And.Contains(exception.Reason).And.DoesNotContain("\n");

        // With the inner exceptions and stack traces, because a caller can log those.
        var everything = exception + string.Join('\n', _log.Entries);
        await Assert.That(everything).DoesNotContain("hunter2").And.DoesNotContain(TestCertificates.Password).And.DoesNotContain("BEGIN");
    }

    private sealed class UnusableKey : RSA
    {
        public override RSAParameters ExportParameters(bool includePrivateParameters) => throw new CryptographicException("The key store is not available.");

        public override void ImportParameters(RSAParameters parameters) => throw new NotSupportedException();
    }
}

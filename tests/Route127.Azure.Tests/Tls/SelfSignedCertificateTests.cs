using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Route127.Azure.Tls;

namespace Route127.Azure.Tests.Tls;

public class SelfSignedCertificateTests
{
    private static readonly DateTimeOffset Now = new(2026, 3, 4, 5, 6, 7, TimeSpan.Zero);

    [Test]
    public async Task Has_the_names_that_clients_use_and_the_extra_hosts()
    {
        using var created = Create(["example.test", "my_bus-1", "10.1.2.3", "fd00::1", "LOCALHOST", "0:0:0:0:0:0:0:1"], "container-1");

        var names = created.Certificate.Extensions.OfType<X509SubjectAlternativeNameExtension>().Single();

        await Assert.That(string.Join(' ', names.EnumerateDnsNames())).IsEqualTo("localhost host.docker.internal servicebus-emulator container-1 example.test my_bus-1");
        await Assert.That(string.Join(' ', names.EnumerateIPAddresses())).IsEqualTo("127.0.0.1 ::1 10.1.2.3 fd00::1");
    }

    [Test]
    public async Task Loader_adds_the_host_name_of_the_machine_and_the_extra_hosts()
    {
        using var created = await ServerCertificateLoader.LoadAsync(
            new TlsOptions { SelfSigned = true, SelfSignedHosts = ["example.test"] }, new FakeTimeProvider(Now), NullLogger.Instance);

        await Assert.That(created!.Certificate.MatchesHostname("example.test")).IsTrue();
        await Assert.That(created.Certificate.MatchesHostname(Dns.GetHostName())).IsTrue();
    }

    [Test]
    public async Task Is_a_P256_certificate_for_server_authentication()
    {
        using var created = Create([], "container-1");
        var certificate = created.Certificate;

        using var key = certificate.GetECDsaPrivateKey();
        await Assert.That(key!.ExportParameters(false).Curve.Oid.Value).IsEqualTo("1.2.840.10045.3.1.7");
        await Assert.That(certificate.Extensions.OfType<X509KeyUsageExtension>().Single().KeyUsages).IsEqualTo(X509KeyUsageFlags.DigitalSignature);
        await Assert.That(certificate.Extensions.OfType<X509EnhancedKeyUsageExtension>().Single().EnhancedKeyUsages.Cast<Oid>().Single().Value).IsEqualTo("1.3.6.1.5.5.7.3.1");
        await Assert.That(certificate.Extensions.OfType<X509BasicConstraintsExtension>().Single().CertificateAuthority).IsFalse();
        await Assert.That(created.Intermediates.Count).IsEqualTo(0);
    }

    [Test]
    public async Task Is_valid_from_one_day_ago_until_one_year_from_now()
    {
        using var created = Create([], "container-1");

        await Assert.That(created.Certificate.NotBefore.ToUniversalTime()).IsEqualTo(Now.AddDays(-1).UtcDateTime);
        await Assert.That(created.Certificate.NotAfter.ToUniversalTime()).IsEqualTo(Now.AddYears(1).UtcDateTime);
    }

    [Test]
    public async Task Each_one_is_different()
    {
        using var first = Create([], "container-1");
        using var second = Create([], "container-1");

        await Assert.That(first.Certificate.SerialNumber).IsNotEqualTo(second.Certificate.SerialNumber);
        await Assert.That(first.Certificate.GetPublicKeyString()).IsNotEqualTo(second.Certificate.GetPublicKeyString());
    }

    [Test]
    public async Task Public_PEM_has_no_private_key()
    {
        using var created = Create([], "container-1");

        var pem = created.ExportPublicPem();

        using var read = X509Certificate2.CreateFromPem(pem);
        await Assert.That(read.Thumbprint).IsEqualTo(created.Certificate.Thumbprint);
        await Assert.That(read.HasPrivateKey).IsFalse();
        await Assert.That(pem).DoesNotContain("PRIVATE KEY");
    }

    [Test]
    public async Task Public_PEM_can_be_joined_with_other_PEM_files()
    {
        using var first = Create([], "container-1");
        using var second = Create([], "container-2");

        var read = new X509Certificate2Collection();
        read.ImportFromPem(first.ExportPublicPem() + second.ExportPublicPem());

        await Assert.That(read.Select(certificate => certificate.Thumbprint).ToArray())
            .IsEquivalentTo([first.Certificate.Thumbprint, second.Certificate.Thumbprint]);
        foreach (var certificate in read)
        {
            certificate.Dispose();
        }
    }

    [Test]
    public async Task A_machine_name_that_is_not_a_DNS_name_is_left_out()
    {
        using var created = Create([], "Somebody's machine");

        var names = created.Certificate.Extensions.OfType<X509SubjectAlternativeNameExtension>().Single();
        await Assert.That(names.EnumerateDnsNames().Count()).IsEqualTo(3);
    }

    [Test]
    [Arguments("")]
    [Arguments(" ")]
    [Arguments("a b")]
    [Arguments("a..b")]
    [Arguments("example.com.")]
    [Arguments("-a")]
    [Arguments("a-")]
    [Arguments("*.example.com")]
    [Arguments("example.com:5671")]
    [Arguments("https://example.com")]
    [Arguments("münchen.example")]
    [Arguments("1")]
    [Arguments("1.2.3")]
    [Arguments("1.2.3.400")]
    [Arguments("010.1.2.3")]
    [Arguments("[::1]")]
    [Arguments("[::1]:80")]
    [Arguments("fe80::1%1")]
    [Arguments("::12345")]
    public async Task An_extra_host_that_is_not_valid_is_refused(string host)
    {
        var exception = (await Assert.That(() => Create(["example.test", host], "container-1")).Throws<TlsOptionsException>())!;

        await Assert.That(exception.Option).IsEqualTo(TlsOption.SelfSignedHosts);
        await Assert.That(exception.Reason).Contains($"'{host}'");
    }

    [Test]
    public async Task An_error_has_one_line_when_the_host_has_more()
    {
        var exception = (await Assert.That(() => Create(["example.test\r\nother.test"], "container-1")).Throws<TlsOptionsException>())!;

        await Assert.That(exception.Reason).Contains("'example.test other.test'");
        await Assert.That(exception.Message).EndsWith(exception.Reason);
    }

    [Test]
    public async Task An_extra_host_that_is_not_valid_is_refused_when_the_machine_has_the_same_name()
    {
        const string name = "Somebody's machine";

        await Assert.That(() => Create([name], name)).Throws<TlsOptionsException>();
    }

    [Test]
    public async Task Long_names_have_the_limits_of_DNS()
    {
        var label = new string('a', 63);
        var longest = $"{label}.{label}.{label}.{new string('a', 61)}";

        using var created = Create([longest], "container-1");

        await Assert.That(created.Certificate.MatchesHostname(longest)).IsTrue();
        await Assert.That(() => Create([longest + "a"], "container-1")).Throws<TlsOptionsException>();
        await Assert.That(() => Create([label + "a"], "container-1")).Throws<TlsOptionsException>();
    }

    private static ServerCertificate Create(string[] extraHosts, string machineName) =>
        SelfSignedCertificate.Create(extraHosts, machineName, new FakeTimeProvider(Now));
}

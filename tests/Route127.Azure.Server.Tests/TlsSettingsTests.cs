using Route127.Azure.Tests;
using Route127.Azure.Tls;

namespace Route127.Azure.Server.Tests;

public class TlsSettingsTests
{
    private const int HttpPort = 5300;

    [Test]
    [Arguments(null)]
    [Arguments("")]
    public async Task Tls_is_off_without_values(string? value)
    {
        var accepted = TlsSettings.TryParse(_ => value, HttpPort, out var settings, out var error);

        await Assert.That(accepted).IsTrue();
        await Assert.That(settings!.Options).IsNull();
        await Assert.That(error).IsNull();
    }

    [Test]
    public async Task Tls_that_is_off_does_not_reserve_its_default_port()
    {
        await Assert.That(TlsSettings.TryParse(_ => null, httpPort: TlsSettings.DefaultPort, out _, out _)).IsTrue();
    }

    [Test]
    public async Task Certificate_file_with_its_options()
    {
        var (settings, _) = Parse(
            (TlsSettings.CertificatePathVariable, "/tls/tls.crt"), (TlsSettings.KeyPathVariable, "/tls/tls.key"),
            (TlsSettings.PasswordVariable, "secret"), (TlsSettings.SelfSignedVariable, "false"), (TlsSettings.PortVariable, "443"));

        await Assert.That(settings!.Port).IsEqualTo(443);
        await Assert.That(settings.Options!.CertificatePath).IsEqualTo("/tls/tls.crt");
        await Assert.That(settings.Options.KeyPath).IsEqualTo("/tls/tls.key");
        await Assert.That(settings.Options.Password).IsEqualTo("secret");
        await Assert.That(settings.Options.SelfSigned).IsFalse();
        await Assert.That(settings.Options.SelfSignedHosts).IsEmpty();
    }

    [Test]
    [Arguments("true")]
    [Arguments("True")]
    public async Task Self_signed_certificate_with_extra_hosts(string value)
    {
        var (settings, _) = Parse((TlsSettings.SelfSignedVariable, value), (TlsSettings.SelfSignedHostsVariable, "route127, 10.0.0.1 ,::2"));

        await Assert.That(settings!.Port).IsEqualTo(5671);
        await Assert.That(settings.Options!.SelfSigned).IsTrue();
        await Assert.That(settings.Options.SelfSignedHosts.SequenceEqual(["route127", "10.0.0.1", "::2"])).IsTrue();
    }

    [Test]
    [Arguments("1")]
    [Arguments("yes")]
    [Arguments(" ")]
    public async Task Self_signed_must_be_true_or_false(string value)
    {
        var (_, error) = Parse((TlsSettings.SelfSignedVariable, value));

        await Assert.That(error).IsEqualTo($"ROUTE127_TLS_SELF_SIGNED must be true or false, but it is '{value}'.");
    }

    [Test]
    [Arguments("0")]
    [Arguments("65536")]
    [Arguments("-1")]
    [Arguments(" ")]
    [Arguments("abc")]
    [Arguments("5672")]
    [Arguments("5300")]
    public async Task Port_must_be_a_free_port(string value)
    {
        var (_, error) = Parse((TlsSettings.SelfSignedVariable, "true"), (TlsSettings.PortVariable, value));

        await Assert.That(error).StartsWith("ROUTE127_TLS_PORT must be ").And.Contains(value);
    }

    [Test]
    public async Task Default_port_cannot_be_the_http_port()
    {
        var accepted = TlsSettings.TryParse(
            name => name == TlsSettings.SelfSignedVariable ? "true" : null, httpPort: TlsSettings.DefaultPort, out _, out var error);

        await Assert.That(accepted).IsFalse();
        await Assert.That(error).StartsWith("ROUTE127_TLS_PORT must be ");
    }

    [Test]
    public async Task Port_without_a_certificate_is_an_error()
    {
        var (_, error) = Parse((TlsSettings.PortVariable, "443"));

        await Assert.That(error).StartsWith("ROUTE127_TLS_PORT is set, but TLS is off.");
    }

    /// <summary>The library refuses each of these when the server starts, so they must reach it.</summary>
    [Test]
    [Arguments(TlsSettings.KeyPathVariable, "/tls/tls.key")]
    [Arguments(TlsSettings.PasswordVariable, "secret")]
    [Arguments(TlsSettings.SelfSignedHostsVariable, "route127")]
    [Arguments(TlsSettings.CertificatePathVariable, "/missing/tls.crt")]
    public async Task Error_of_the_library_names_the_variable(string variable, string value)
    {
        var (settings, _) = Parse((variable, value));

        var exception = await Assert.That(async () => await TestServer.StartAsync(new EmulatorServerOptions { Tls = settings!.Options }))
            .Throws<TlsOptionsException>();

        await Assert.That(TlsSettings.Describe(exception!)).StartsWith($"{variable} is not valid. ").And.DoesNotContain("secret");
    }

    [Test]
    public async Task Every_option_has_a_variable()
    {
        var variables = Enum.GetValues<TlsOption>().Select(option => TlsSettings.Describe(new TlsOptionsException(option, "Reason.")).Split(' ')[0]).ToList();

        await Assert.That(variables.Distinct().Count()).IsEqualTo(variables.Count);
        await Assert.That(variables.All(variable => variable.StartsWith("ROUTE127_TLS_", StringComparison.Ordinal))).IsTrue();
    }

    private static (TlsSettings? Settings, string? Error) Parse(params (string Name, string Value)[] variables)
    {
        var values = variables.ToDictionary(variable => variable.Name, variable => variable.Value);
        TlsSettings.TryParse(values.GetValueOrDefault, HttpPort, out var settings, out var error);
        return (settings, error);
    }
}

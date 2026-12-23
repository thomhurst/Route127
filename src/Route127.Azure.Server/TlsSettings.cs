using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using Route127.Azure.Tls;

namespace Route127.Azure.Server;

/// <summary>The settings for the listener with TLS.</summary>
/// <param name="Options">Where the certificate comes from, or null when TLS is off.</param>
/// <param name="Port">The port inside the container.</param>
internal sealed record TlsSettings(TlsOptions? Options, int Port)
{
    public const string CertificatePathVariable = "ROUTE127_TLS_CERT_PATH";
    public const string KeyPathVariable = "ROUTE127_TLS_KEY_PATH";
    public const string PasswordVariable = "ROUTE127_TLS_CERT_PASSWORD";
    public const string SelfSignedVariable = "ROUTE127_TLS_SELF_SIGNED";
    public const string SelfSignedHostsVariable = "ROUTE127_TLS_SELF_SIGNED_HOSTS";
    public const string PortVariable = "ROUTE127_TLS_PORT";
    public const int DefaultPort = 5671;

    /// <summary>
    /// Reads the variables. Docker Compose can pass an empty string for an unset variable. The library checks the certificate
    /// options when the server starts, and <see cref="Describe"/> translates its error.
    /// </summary>
    /// <param name="getVariable">Returns the value of a variable.</param>
    /// <param name="httpPort">The port for HTTP only, which this listener cannot use.</param>
    /// <param name="settings">The settings.</param>
    /// <param name="error">What is wrong with a value.</param>
    public static bool TryParse(
        Func<string, string?> getVariable, int httpPort, [NotNullWhen(true)] out TlsSettings? settings, [NotNullWhen(false)] out string? error)
    {
        settings = null;
        var selfSigned = false;
        var selfSignedText = getVariable(SelfSignedVariable);
        if (!string.IsNullOrEmpty(selfSignedText) && !bool.TryParse(selfSignedText, out selfSigned))
        {
            error = $"{SelfSignedVariable} must be true or false, but it is '{selfSignedText}'.";
            return false;
        }

        var hosts = getVariable(SelfSignedHostsVariable);
        var options = new TlsOptions
        {
            CertificatePath = getVariable(CertificatePathVariable),
            KeyPath = getVariable(KeyPathVariable),
            Password = getVariable(PasswordVariable),
            SelfSigned = selfSigned,
            SelfSignedHosts = string.IsNullOrEmpty(hosts) ? [] : hosts.Split(',', StringSplitOptions.TrimEntries),
        };
        var isOn = selfSigned || !string.IsNullOrEmpty(options.CertificatePath);

        if (!TryParsePort(getVariable(PortVariable), isOn, httpPort, out var port, out error))
        {
            return false;
        }

        // An option without a certificate is an error, which the library reports. Without any option, it has nothing to do.
        var hasOption = isOn || !string.IsNullOrEmpty(options.KeyPath) || !string.IsNullOrEmpty(options.Password) || options.SelfSignedHosts.Count > 0;
        settings = new TlsSettings(hasOption ? options : null, port);
        return true;
    }

    /// <summary>Returns the text of an error with the name of the variable instead of the option.</summary>
    public static string Describe(TlsOptionsException exception)
    {
        var variable = exception.Option switch
        {
            TlsOption.CertificatePath => CertificatePathVariable,
            TlsOption.KeyPath => KeyPathVariable,
            TlsOption.Password => PasswordVariable,
            TlsOption.SelfSigned => SelfSignedVariable,
            TlsOption.SelfSignedHosts => SelfSignedHostsVariable,
            _ => throw new ArgumentOutOfRangeException(nameof(exception), exception.Option, "The option has no variable."),
        };
        return $"{variable} is not valid. {exception.Reason}";
    }

    private static bool TryParsePort(string? value, bool isOn, int httpPort, out int port, [NotNullWhen(false)] out string? error)
    {
        error = null;
        port = DefaultPort;

        if (!string.IsNullOrEmpty(value))
        {
            if (!int.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out port) || port is < 1 or > 65535)
            {
                error = $"{PortVariable} must be a port from 1 to 65535, but it is '{value}'.";
                return false;
            }

            if (!isOn)
            {
                error = $"{PortVariable} is set, but TLS is off. Set {CertificatePathVariable}, or set {SelfSignedVariable} to true.";
                return false;
            }
        }

        if (isOn && (port == EmulatorPorts.Amqp || port == httpPort))
        {
            error = $"{PortVariable} must be another port than {port}, which Route127 already uses without TLS.";
            return false;
        }

        return true;
    }
}

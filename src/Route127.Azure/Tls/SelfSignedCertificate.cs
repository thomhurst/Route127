using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace Route127.Azure.Tls;

/// <summary>Creates a certificate for a server whose clients have no other certificate to trust.</summary>
internal static class SelfSignedCertificate
{
    /// <summary>Creates a certificate that is valid from one day ago, for clients with a slow clock, until one year from now.</summary>
    /// <param name="extraHosts">DNS names and IP addresses to add to those that every certificate has.</param>
    /// <param name="machineName">The host name of the machine. It is left out when it is not a valid DNS name.</param>
    /// <param name="clock">The connection clock. Never the broker clock.</param>
    /// <exception cref="TlsOptionsException">An extra host is not valid, or the operating system cannot use the new key.</exception>
    public static ServerCertificate Create(IReadOnlyList<string> extraHosts, string machineName, TimeProvider clock)
    {
        var names = GetAlternativeNames(extraHosts, machineName);

        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest("CN=Route127.Azure", key, HashAlgorithmName.SHA256);
        request.CertificateExtensions.Add(names);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(certificateAuthority: false, hasPathLengthConstraint: false, pathLengthConstraint: 0, critical: true));
        request.CertificateExtensions.Add(new X509KeyUsageExtension(X509KeyUsageFlags.DigitalSignature, critical: true));
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension([new Oid(CertificateExtensions.ServerAuthentication)], critical: false));
        request.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(request.PublicKey, critical: false));

        var now = clock.GetUtcNow();
        using var publicPart = request.Create(
            request.SubjectName, X509SignatureGenerator.CreateForECDsa(key), now.AddDays(-1), now.AddYears(1), CreateSerialNumber());
        return new ServerCertificate(publicPart.WithServerKey(key, TlsOption.SelfSigned, "The new private key"), []);
    }

    private static byte[] CreateSerialNumber()
    {
        var serialNumber = RandomNumberGenerator.GetBytes(16);
        // A serial number is positive, and its first byte is not zero.
        serialNumber[0] = (byte)(serialNumber[0] & 0x7F | 0x40);
        return serialNumber;
    }

    private static X509Extension GetAlternativeNames(IReadOnlyList<string> extraHosts, string machineName)
    {
        var builder = new SubjectAlternativeNameBuilder();
        var added = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        // The user did not set the machine name here, so it is no error when a certificate cannot have it.
        string[] machineNames = TryParseAddress(machineName, out _) || IsDnsName(machineName) ? [machineName] : [];

        foreach (var host in (string[])["localhost", "127.0.0.1", "::1", "host.docker.internal", "servicebus-emulator", .. machineNames, .. extraHosts])
        {
            if (TryParseAddress(host, out var address))
            {
                if (added.Add(address.ToString()))
                {
                    builder.AddIpAddress(address);
                }
            }
            else if (IsDnsName(host))
            {
                if (added.Add(host))
                {
                    builder.AddDnsName(host);
                }
            }
            else
            {
                throw new TlsOptionsException(TlsOption.SelfSignedHosts, $"'{host}' is neither a DNS name nor an IP address.");
            }
        }

        return builder.Build();
    }

    /// <summary>Accepts only the usual notations. <see cref="IPAddress"/> also reads "1", "[::1]:80" and "fe80::1%eth0".</summary>
    private static bool TryParseAddress(string host, out IPAddress address)
    {
        if (!IPAddress.TryParse(host, out var parsed))
        {
            address = IPAddress.None;
            return false;
        }

        address = parsed;
        return parsed.AddressFamily == AddressFamily.InterNetwork
            ? parsed.ToString() == host
            : host.AsSpan().IndexOfAny("[]%") < 0;
    }

    /// <summary>Also accepts underscores, because names of containers can have them.</summary>
    private static bool IsDnsName(string host)
    {
        if (host.Length is 0 or > 253)
        {
            return false;
        }

        var labels = host.Split('.');
        // A name that ends in a number is a wrong IPv4 address.
        return labels.All(IsLabel) && !labels[^1].All(char.IsAsciiDigit);

        static bool IsLabel(string label) =>
            label.Length is > 0 and <= 63
            && label[0] != '-'
            && label[^1] != '-'
            && label.All(character => char.IsAsciiLetterOrDigit(character) || character is '-' or '_');
    }
}

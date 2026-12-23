using System.Net.Security;
using System.Security.Cryptography.X509Certificates;

namespace Route127.Azure.Tls;

/// <summary>The certificate that a TLS server presents. Whoever receives it disposes it, after the last handshake.</summary>
internal sealed class ServerCertificate : IDisposable
{
    /// <summary>Takes ownership of all certificates.</summary>
    public ServerCertificate(X509Certificate2 certificate, X509Certificate2Collection intermediates)
    {
        Certificate = certificate;
        Intermediates = intermediates;
    }

    /// <summary>The certificate of the server, with its private key.</summary>
    public X509Certificate2 Certificate { get; }

    /// <summary>The other certificates of the file, which clients need when they trust only the root. Send only their public parts.</summary>
    public X509Certificate2Collection Intermediates { get; }

    /// <summary>Prepares the certificate for handshakes. Never uses the network, so a start cannot wait for it.</summary>
    public SslStreamCertificateContext CreateContext() => SslStreamCertificateContext.Create(Certificate, Intermediates, offline: true);

    /// <summary>The certificate of the server as PEM, without its private key. It ends with a line break, so users can join it with other PEM files.</summary>
    public string ExportPublicPem() => Certificate.ExportCertificatePem() + "\n";

    public void Dispose()
    {
        Certificate.Dispose();
        Intermediates.DisposeAll();
    }
}

using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;

namespace Route127.Azure.Tls;

internal static class CertificateExtensions
{
    /// <summary>The key usage of a TLS server. https://www.rfc-editor.org/rfc/rfc5280#section-4.2.1.12</summary>
    public const string ServerAuthentication = "1.3.6.1.5.5.7.3.1";

    /// <summary>
    /// Adds a private key to a certificate, in a form that a TLS server can use on every operating system. The caller keeps
    /// ownership of the certificate and the key.
    /// </summary>
    /// <param name="certificate">The certificate without a key.</param>
    /// <param name="key">The private key.</param>
    /// <param name="keyOption">The option that the key comes from, for the error.</param>
    /// <param name="keyName">What to call the key in the error, at the start of a sentence.</param>
    /// <exception cref="ArgumentException">The key does not belong to the certificate.</exception>
    /// <exception cref="TlsOptionsException">The operating system cannot use the key, for example because its key store is not available.</exception>
    public static X509Certificate2 WithServerKey(this X509Certificate2 certificate, AsymmetricAlgorithm key, TlsOption keyOption, string keyName)
    {
        try
        {
            return AddServerKey(certificate, key);
        }
        catch (CryptographicException exception)
        {
            throw new TlsOptionsException(
                keyOption, $"{keyName} cannot be used for TLS. On Windows, the user of this process must be able to add keys to the key store.", exception);
        }
    }

    private static X509Certificate2 AddServerKey(X509Certificate2 certificate, AsymmetricAlgorithm key)
    {
        var result = key switch
        {
            RSA rsa => certificate.CopyWithPrivateKey(rsa),
            ECDsa ecdsa => certificate.CopyWithPrivateKey(ecdsa),
            _ => throw new ArgumentException("The key is neither RSA nor ECDSA.", nameof(key)),
        };

        if (!OperatingSystem.IsWindows())
        {
            return result;
        }

        // TLS on Windows cannot use a key that exists only in this process, and importing a PFX puts it in the key store.
        // Windows removes it from there when the certificate is disposed. https://github.com/dotnet/runtime/issues/23749
        using (result)
        {
            return X509CertificateLoader.LoadPkcs12(result.Export(X509ContentType.Pkcs12), password: null);
        }
    }

    public static void DisposeAll(this X509Certificate2Collection certificates)
    {
        foreach (var certificate in certificates)
        {
            certificate.Dispose();
        }
    }
}

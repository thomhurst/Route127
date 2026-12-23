using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.Pkcs;
using System.Security.Cryptography.X509Certificates;

namespace Route127.Azure.Tests.Tls;

/// <summary>A root, an intermediate and a server certificate for this machine, and files made from them. All are created for one test.</summary>
internal sealed class TestCertificates : IDisposable
{
    public const string Password = "correct horse battery staple";

    /// <summary>Every certificate is valid for a year on both sides of this time.</summary>
    public static readonly DateTimeOffset Now = new(DateTimeOffset.UtcNow.UtcDateTime.Date, TimeSpan.Zero);

    private static readonly PbeParameters Encryption = new(PbeEncryptionAlgorithm.Aes256Cbc, HashAlgorithmName.SHA256, 2_000);

    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("route127-tls-");
    private readonly X509Certificate2 _intermediate;

    public TestCertificates(bool rsa = false, string? usage = "1.3.6.1.5.5.7.3.1")
    {
        using var rootKey = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        using var intermediateKey = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        // Tests run at the same time with different keys. With equal names, Windows could try the issuer of another test.
        var id = RandomNumberGenerator.GetHexString(16);
        Root = Issue($"CN=Test root {id}", rootKey, issuer: null, rootKey, authority: true, usage: null);
        _intermediate = Issue($"CN=Test intermediate {id}", intermediateKey, Root, rootKey, authority: true, usage: null);
        Key = rsa ? RSA.Create(2048) : ECDsa.Create(ECCurve.NamedCurves.nistP256);
        Server = Issue($"CN=Test server {id}", Key, _intermediate, intermediateKey, authority: false, usage);
    }

    /// <summary>The certificate that clients trust.</summary>
    public X509Certificate2 Root { get; }

    /// <summary>The subject of the certificate that issued <see cref="Server"/>.</summary>
    public string IntermediateSubject => _intermediate.Subject;

    /// <summary>The public part of the certificate of the server.</summary>
    public X509Certificate2 Server { get; }

    /// <summary>The private key of <see cref="Server"/>.</summary>
    public AsymmetricAlgorithm Key { get; }

    public string CertificatePem => Server.ExportCertificatePem() + "\n";

    public string ChainPem => CertificatePem + _intermediate.ExportCertificatePem() + "\n";

    public string KeyPem => Key.ExportPkcs8PrivateKeyPem() + "\n";

    public string EncryptedKeyPem => Key.ExportEncryptedPkcs8PrivateKeyPem(Password, Encryption) + "\n";

    public string DirectoryPath => _directory.FullName;

    public string Write(string name, string text) => Write(name, System.Text.Encoding.UTF8.GetBytes(text));

    public string Write(string name, byte[] content)
    {
        var path = Path.Combine(_directory.FullName, name);
        File.WriteAllBytes(path, content);
        return path;
    }

    /// <summary>Creates a PFX file with the server certificate and the intermediate.</summary>
    /// <param name="password">The password, or null for a file without one.</param>
    /// <param name="key">The key to put beside the certificate. By default the right one.</param>
    /// <param name="withKey">Whether the file has a key.</param>
    public byte[] CreatePfx(string? password, AsymmetricAlgorithm? key = null, bool withKey = true)
    {
        var keyId = new Pkcs9LocalKeyId([1]);
        var certificates = new Pkcs12SafeContents();
        // The server certificate is not the first, because the order in a PFX file means nothing.
        certificates.AddCertificate(_intermediate);
        certificates.AddCertificate(Server).Attributes.Add(keyId);
        var keys = new Pkcs12SafeContents();
        if (withKey)
        {
            keys.AddShroudedKey(key ?? Key, password, Encryption).Attributes.Add(keyId);
        }

        var builder = new Pkcs12Builder();
        builder.AddSafeContentsEncrypted(certificates, password, Encryption);
        builder.AddSafeContentsUnencrypted(keys);
        builder.SealWithMac(password, HashAlgorithmName.SHA256, 2_000);
        return builder.Encode();
    }

    public void Dispose()
    {
        Root.Dispose();
        _intermediate.Dispose();
        Server.Dispose();
        Key.Dispose();
        _directory.Delete(recursive: true);
    }

    private static X509Certificate2 Issue(string name, AsymmetricAlgorithm key, X509Certificate2? issuer, ECDsa issuerKey, bool authority, string? usage)
    {
        var request = key is RSA rsa
            ? new CertificateRequest(name, rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1)
            : new CertificateRequest(name, (ECDsa)key, HashAlgorithmName.SHA256);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(authority, false, 0, true));
        request.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(request.PublicKey, false));
        if (issuer is not null)
        {
            // Names the key of the issuer. https://www.rfc-editor.org/rfc/rfc5280#section-4.2.1.1
            request.CertificateExtensions.Add(X509AuthorityKeyIdentifierExtension.CreateFromCertificate(issuer, includeKeyIdentifier: true, includeIssuerAndSerial: false));
        }

        request.CertificateExtensions.Add(new X509KeyUsageExtension(authority ? X509KeyUsageFlags.KeyCertSign : X509KeyUsageFlags.DigitalSignature, true));

        if (usage is not null)
        {
            request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension([new Oid(usage)], false));
        }

        if (!authority)
        {
            var names = new SubjectAlternativeNameBuilder();
            names.AddDnsName("localhost");
            names.AddIpAddress(IPAddress.Loopback);
            request.CertificateExtensions.Add(names.Build());
        }

        return request.Create(
            issuer?.SubjectName ?? request.SubjectName, X509SignatureGenerator.CreateForECDsa(issuerKey), Now.AddYears(-1), Now.AddYears(1),
            RandomNumberGenerator.GetBytes(8));
    }
}

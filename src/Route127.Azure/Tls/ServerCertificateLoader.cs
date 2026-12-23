using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Microsoft.Extensions.Logging;

namespace Route127.Azure.Tls;

/// <summary>Gets the certificate that <see cref="TlsOptions"/> asks for.</summary>
internal static partial class ServerCertificateLoader
{
    private const string EncryptedKeyLabel = "ENCRYPTED PRIVATE KEY";

    // The error code of Windows for a wrong password. .NET uses it on every operating system.
    private const int InvalidPassword = unchecked((int)0x80070056);

    /// <summary>
    /// Checks the options, then reads or creates the certificate. Writes nothing to disk, except that Windows and macOS keep
    /// the private key in a key store until the certificate is disposed:
    /// https://learn.microsoft.com/dotnet/standard/security/cross-platform-cryptography
    /// </summary>
    /// <param name="options">The options.</param>
    /// <param name="clock">The connection clock. Never the broker clock.</param>
    /// <param name="logger">Gets a warning when the certificate is not valid at this time.</param>
    /// <param name="cancellationToken">Stops reading.</param>
    /// <returns>The certificate, which the caller disposes, or null when the options leave TLS off.</returns>
    /// <exception cref="TlsOptionsException">An option cannot be used.</exception>
    public static async Task<ServerCertificate?> LoadAsync(TlsOptions options, TimeProvider clock, ILogger logger, CancellationToken cancellationToken = default)
    {
        CheckCombination(options);

        if (options.SelfSigned)
        {
            return SelfSignedCertificate.Create(options.SelfSignedHosts, Dns.GetHostName(), clock);
        }

        if (string.IsNullOrEmpty(options.CertificatePath))
        {
            return null;
        }

        var loaded = await LoadFilesAsync(options, options.CertificatePath, cancellationToken).ConfigureAwait(false);
        try
        {
            CheckUsage(loaded.Certificate, options.CertificatePath);
            WarnIfNotValidNow(loaded.Certificate, options.CertificatePath, clock.GetUtcNow(), logger);
            return loaded;
        }
        catch
        {
            loaded.Dispose();
            throw;
        }
    }

    /// <summary>Refuses an option that would have no effect, because the user expects one.</summary>
    private static void CheckCombination(TlsOptions options)
    {
        var hasCertificate = !string.IsNullOrEmpty(options.CertificatePath);

        if (options.SelfSigned && hasCertificate)
        {
            throw new TlsOptionsException(TlsOption.SelfSigned, "A self-signed certificate cannot be used together with a certificate file. Choose one.");
        }

        if (!hasCertificate && !string.IsNullOrEmpty(options.KeyPath))
        {
            throw new TlsOptionsException(TlsOption.KeyPath, "A private key needs a certificate file, but none is set.");
        }

        if (!hasCertificate && !string.IsNullOrEmpty(options.Password))
        {
            throw new TlsOptionsException(TlsOption.Password, "A password needs a certificate file, but none is set.");
        }

        if (!options.SelfSigned && options.SelfSignedHosts.Count > 0)
        {
            throw new TlsOptionsException(TlsOption.SelfSignedHosts, "Extra hosts need a self-signed certificate, but that is not turned on.");
        }
    }

    private static async Task<ServerCertificate> LoadFilesAsync(TlsOptions options, string path, CancellationToken cancellationToken)
    {
        var content = await ReadFileAsync(TlsOption.CertificatePath, path, cancellationToken).ConfigureAwait(false);
        var hasKeyFile = !string.IsNullOrEmpty(options.KeyPath);

        if (content.AsSpan().IndexOf("-----BEGIN "u8) < 0)
        {
            return hasKeyFile
                ? throw new TlsOptionsException(TlsOption.KeyPath, $"A separate private key needs a certificate in a PEM file, but {path} is not one. A PFX file has its own key.")
                : LoadPfx(content, path, options.Password);
        }

        var certificateText = Encoding.UTF8.GetString(content);
        if (!hasKeyFile)
        {
            return LoadPem(certificateText, path, certificateText, TlsOption.CertificatePath, path, options.Password);
        }

        var key = await ReadFileAsync(TlsOption.KeyPath, options.KeyPath!, cancellationToken).ConfigureAwait(false);
        return LoadPem(certificateText, path, Encoding.UTF8.GetString(key), TlsOption.KeyPath, options.KeyPath!, options.Password);
    }

    private static async Task<byte[]> ReadFileAsync(TlsOption option, string path, CancellationToken cancellationToken)
    {
        try
        {
            return await File.ReadAllBytesAsync(path, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (UnreadableFile.IsReadError(exception))
        {
            throw new TlsOptionsException(option, $"{path} cannot be read. {UnreadableFile.GetReason(path, exception)}", exception);
        }
    }

    private static ServerCertificate LoadPem(string certificateText, string path, string keyText, TlsOption keyOption, string keyPath, string? password)
    {
        var certificates = new X509Certificate2Collection();
        try
        {
            try
            {
                certificates.ImportFromPem(certificateText);
            }
            catch (CryptographicException exception)
            {
                throw new TlsOptionsException(TlsOption.CertificatePath, $"{path} has a certificate that is not valid.", exception);
            }

            if (certificates.Count == 0)
            {
                throw new TlsOptionsException(TlsOption.CertificatePath, $"{path} has no certificate.");
            }

            using var publicPart = certificates[0];
            certificates.RemoveAt(0);

            using var key = ImportKey(keyText, keyOption, keyPath, password, preferEcdsa: !IsRsa(publicPart));
            try
            {
                return new ServerCertificate(publicPart.WithServerKey(key, keyOption, $"The private key in {keyPath}"), certificates);
            }
            catch (ArgumentException exception)
            {
                throw new TlsOptionsException(
                    keyOption, $"The private key in {keyPath} does not belong to the first certificate in {path}, which must be that of the server.", exception);
            }
        }
        catch
        {
            certificates.DisposeAll();
            throw;
        }
    }

    private static AsymmetricAlgorithm ImportKey(string text, TlsOption option, string path, string? password, bool preferEcdsa)
    {
        if (!TryFindKey(text, out var pem, out var isEncrypted))
        {
            // PEM readers skip these, because PEM has no headers since RFC 7468.
            throw text.Contains("Proc-Type: 4,ENCRYPTED", StringComparison.Ordinal)
                ? new TlsOptionsException(option, $"The private key in {path} uses the old encryption of OpenSSL. Convert it with 'openssl pkcs8 -topk8'.")
                : new TlsOptionsException(option, $"{path} has no private key.");
        }

        if (isEncrypted && string.IsNullOrEmpty(password))
        {
            throw new TlsOptionsException(TlsOption.Password, $"The private key in {path} is encrypted, but no password is set.");
        }

        // Tries both, so that a key of the wrong kind is not reported as a wrong password.
        var encryptedPassword = isEncrypted ? password : null;
        return TryImport(preferEcdsa ? ECDsa.Create() : RSA.Create(), pem, encryptedPassword)
            ?? TryImport(preferEcdsa ? RSA.Create() : ECDsa.Create(), pem, encryptedPassword)
            ?? throw (isEncrypted
                ? new TlsOptionsException(TlsOption.Password, $"The private key in {path} cannot be decrypted. The password is wrong, or the key is damaged or is neither RSA nor ECDSA.")
                : new TlsOptionsException(option, $"The private key in {path} is damaged, or is neither RSA nor ECDSA."));
    }

    private static AsymmetricAlgorithm? TryImport(AsymmetricAlgorithm key, ReadOnlySpan<char> pem, string? password)
    {
        try
        {
            if (password is null)
            {
                key.ImportFromPem(pem);
            }
            else
            {
                key.ImportFromEncryptedPem(pem, password);
            }

            return key;
        }
        // An ArgumentException means that the label is for another algorithm.
        catch (Exception exception) when (exception is CryptographicException or ArgumentException or PlatformNotSupportedException)
        {
            key.Dispose();
            return null;
        }
    }

    /// <summary>Finds the first private key in a file that can also have certificates and parameters.</summary>
    private static bool TryFindKey(string text, out ReadOnlySpan<char> pem, out bool isEncrypted)
    {
        ReadOnlySpan<char> remaining = text;
        while (PemEncoding.TryFind(remaining, out var fields))
        {
            var label = remaining[fields.Label];
            if (label is "PRIVATE KEY" or "RSA PRIVATE KEY" or "EC PRIVATE KEY" or EncryptedKeyLabel)
            {
                pem = remaining[fields.Location];
                isEncrypted = label is EncryptedKeyLabel;
                return true;
            }

            remaining = remaining[fields.Location.End..];
        }

        pem = default;
        isEncrypted = false;
        return false;
    }

    private static ServerCertificate LoadPfx(byte[] content, string path, string? password)
    {
        X509Certificate2Collection certificates;
        try
        {
            certificates = X509CertificateLoader.LoadPkcs12Collection(content, password);
        }
        catch (CryptographicException exception) when (exception.HResult == InvalidPassword)
        {
            throw new TlsOptionsException(
                TlsOption.Password,
                string.IsNullOrEmpty(password) ? $"{path} needs a password, but none is set." : $"The password for {path} is wrong.",
                exception);
        }
        catch (CryptographicException exception)
        {
            throw new TlsOptionsException(TlsOption.CertificatePath, $"{path} is neither a PEM file nor a valid PFX file.", exception);
        }

        try
        {
            var certificate = certificates.FirstOrDefault(candidate => candidate.HasPrivateKey)
                ?? throw new TlsOptionsException(TlsOption.CertificatePath, $"{path} has no certificate with a private key.");

            if (!KeyMatches(certificate, path))
            {
                throw new TlsOptionsException(TlsOption.CertificatePath, $"The private key in {path} does not belong to its certificate.");
            }

            certificates.Remove(certificate);
            return new ServerCertificate(certificate, certificates);
        }
        catch
        {
            certificates.DisposeAll();
            throw;
        }
    }

    /// <summary>A PFX file can pair a certificate with any key, and loading it does not compare them.</summary>
    private static bool KeyMatches(X509Certificate2 certificate, string path)
    {
        try
        {
            using AsymmetricAlgorithm? publicKey = IsRsa(certificate) ? certificate.GetRSAPublicKey() : certificate.GetECDsaPublicKey();
            using AsymmetricAlgorithm? privateKey = IsRsa(certificate) ? certificate.GetRSAPrivateKey() : certificate.GetECDsaPrivateKey();

            return publicKey is null || privateKey is null
                ? throw new TlsOptionsException(TlsOption.CertificatePath, $"The key in {path} is neither RSA nor ECDSA.")
                : publicKey.ExportSubjectPublicKeyInfo().AsSpan().SequenceEqual(privateKey.ExportSubjectPublicKeyInfo());
        }
        catch (CryptographicException exception)
        {
            throw new TlsOptionsException(TlsOption.CertificatePath, $"The private key in {path} cannot be used.", exception);
        }
    }

    private static bool IsRsa(X509Certificate2 certificate) => certificate.GetKeyAlgorithm() == "1.2.840.113549.1.1.1";

    /// <summary>Kestrel refuses such a certificate too, but not with an error that names the option.</summary>
    private static void CheckUsage(X509Certificate2 certificate, string path)
    {
        var usages = certificate.Extensions.OfType<X509EnhancedKeyUsageExtension>().ToList();
        if (usages.Count > 0 && !usages.Any(usage => usage.EnhancedKeyUsages.Cast<Oid>().Any(oid => oid.Value == CertificateExtensions.ServerAuthentication)))
        {
            throw new TlsOptionsException(TlsOption.CertificatePath, $"The certificate in {path} is not for server authentication.");
        }
    }

    private static void WarnIfNotValidNow(X509Certificate2 certificate, string path, DateTimeOffset now, ILogger logger)
    {
        // Both are in local time.
        DateTimeOffset notBefore = certificate.NotBefore;
        DateTimeOffset notAfter = certificate.NotAfter;

        if (now > notAfter)
        {
            LogExpired(logger, path, notAfter.UtcDateTime);
        }
        else if (now < notBefore)
        {
            LogNotYetValid(logger, path, notBefore.UtcDateTime);
        }
    }

    [LoggerMessage(EventId = 10, Level = LogLevel.Warning, Message = "The TLS certificate in {Path} expired at {NotAfter:u}. Clients that check it will refuse to connect.")]
    private static partial void LogExpired(ILogger logger, string path, DateTime notAfter);

    [LoggerMessage(EventId = 11, Level = LogLevel.Warning, Message = "The TLS certificate in {Path} is not valid before {NotBefore:u}. Clients that check it will refuse to connect.")]
    private static partial void LogNotYetValid(ILogger logger, string path, DateTime notBefore);
}

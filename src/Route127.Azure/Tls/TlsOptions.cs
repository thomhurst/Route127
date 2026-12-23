namespace Route127.Azure.Tls;

/// <summary>
/// Where the TLS certificate of a server comes from: a file, or a self-signed certificate that is created in memory. Without
/// either, TLS is off. An empty text means the same as null, because Docker Compose can pass one for an unset variable.
/// </summary>
internal sealed class TlsOptions
{
    /// <summary>
    /// The path of a PEM file, with the certificate of the server first and then any intermediates, or of a PFX file.
    /// </summary>
    public string? CertificatePath { get; init; }

    /// <summary>
    /// The path of the PEM private key. Without it, the key is in the PEM file of <see cref="CertificatePath"/>. A PFX file
    /// always has its own key.
    /// </summary>
    public string? KeyPath { get; init; }

    /// <summary>The password of the PFX file or of the encrypted PEM key. A PEM key that is not encrypted does not use it.</summary>
    public string? Password { get; init; }

    /// <summary>Creates a self-signed certificate instead of reading one.</summary>
    public bool SelfSigned { get; init; }

    /// <summary>
    /// DNS names and IP addresses for the self-signed certificate, besides those that it always has. An international name
    /// must be in its ASCII form.
    /// </summary>
    public IReadOnlyList<string> SelfSignedHosts { get; init; } = [];
}

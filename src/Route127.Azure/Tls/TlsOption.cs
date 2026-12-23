namespace Route127.Azure.Tls;

/// <summary>Identifies a property of <see cref="TlsOptions"/>, so that a caller can translate it to the name of its own setting.</summary>
internal enum TlsOption
{
    /// <summary><see cref="TlsOptions.CertificatePath"/></summary>
    CertificatePath,

    /// <summary><see cref="TlsOptions.KeyPath"/></summary>
    KeyPath,

    /// <summary><see cref="TlsOptions.Password"/></summary>
    Password,

    /// <summary><see cref="TlsOptions.SelfSigned"/></summary>
    SelfSigned,

    /// <summary><see cref="TlsOptions.SelfSignedHosts"/></summary>
    SelfSignedHosts,
}

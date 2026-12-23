namespace Route127.Azure.Tls;

/// <summary>A TLS option cannot be used. The text never contains the password or key material.</summary>
internal sealed class TlsOptionsException : Exception
{
    /// <summary>Creates the error for one option.</summary>
    /// <param name="option">The option to change.</param>
    /// <param name="reason">
    /// What is wrong, and what to do, without the name of an option. Line breaks, which a path or a host can have, become spaces.
    /// </param>
    /// <param name="innerException">The cause.</param>
    public TlsOptionsException(TlsOption option, string reason, Exception? innerException = null)
        : base($"The TLS option {option} is not valid. {reason.ReplaceLineEndings(" ")}", innerException)
    {
        Option = option;
        Reason = reason.ReplaceLineEndings(" ");
    }

    /// <summary>The option to change.</summary>
    public TlsOption Option { get; }

    /// <summary>What is wrong, for a caller that has its own name for the option.</summary>
    public string Reason { get; }
}

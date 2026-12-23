namespace Route127.Azure.Tls;

/// <summary>A TLS option cannot be used. The text never contains the password or key material.</summary>
internal sealed class TlsOptionsException : Exception
{
    /// <summary>Creates the error for one option.</summary>
    /// <param name="option">The option to change.</param>
    /// <param name="reason">What is wrong, and what to do. One line that does not use the name of an option.</param>
    /// <param name="innerException">The cause.</param>
    public TlsOptionsException(TlsOption option, string reason, Exception? innerException = null)
        : base($"The TLS option {option} is not valid. {reason}", innerException)
    {
        Option = option;
        Reason = reason;
    }

    /// <summary>The option to change.</summary>
    public TlsOption Option { get; }

    /// <summary>What is wrong, for a caller that has its own name for the option.</summary>
    public string Reason { get; }
}

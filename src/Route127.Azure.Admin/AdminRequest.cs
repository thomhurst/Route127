namespace Route127.Azure.Admin;

/// <summary>What a response repeats from its request. Immutable, so any thread can read it.</summary>
public sealed record AdminRequest
{
    /// <summary>The scheme that the client used, for example <c>https</c>.</summary>
    public required string Scheme { get; init; }

    /// <summary>
    /// The host that the client used, with its port if the client gave one. Behind a mapped port only the <c>Host</c> header
    /// has the right value.
    /// </summary>
    public required string Host { get; init; }

    /// <summary>
    /// The path and query, starting with <c>/</c>. The service repeats an encoded <c>/</c> in a name in its decoded form.
    /// </summary>
    public required string Target { get; init; }

    /// <summary>The name of the namespace.</summary>
    public required string NamespaceName { get; init; }

    /// <summary>The version that the client asked for.</summary>
    public required AdminApiVersion ApiVersion { get; init; }

    /// <summary>The absolute URL of the request.</summary>
    internal string Url => $"{Scheme}://{Host}{Target}";
}

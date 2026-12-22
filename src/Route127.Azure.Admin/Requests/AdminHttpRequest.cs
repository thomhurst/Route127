namespace Route127.Azure.Admin;

/// <summary>A request to the management API, without the headers that carry credentials.</summary>
public sealed class AdminHttpRequest
{
    /// <summary>The method, in upper case.</summary>
    public required string Method { get; init; }

    /// <summary>
    /// The path and query exactly as the client sent them. A server that has already decoded the path cannot tell <c>%2F</c>
    /// from <c>%252F</c>.
    /// </summary>
    public required string Target { get; init; }

    /// <summary>The scheme that the client used, for example <c>http</c>.</summary>
    public required string Scheme { get; init; }

    /// <summary>The <c>Host</c> header, with the port if it has one.</summary>
    public required string Host { get; init; }

    /// <summary>Whether the request has an <c>If-Match</c> header, which makes a <c>PUT</c> an update. Its value does not matter.</summary>
    public bool HasIfMatch { get; init; }

    /// <summary>The body. The caller limits its size, and does not change it before the handler returns.</summary>
    public ReadOnlyMemory<byte> Body { get; init; }
}

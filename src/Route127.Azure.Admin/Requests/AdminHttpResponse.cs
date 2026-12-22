namespace Route127.Azure.Admin;

/// <summary>A complete response of the management API.</summary>
public sealed class AdminHttpResponse
{
    /// <summary>The HTTP status code.</summary>
    public required int StatusCode { get; init; }

    /// <summary>The <c>Content-Type</c> header, or null when there is no body.</summary>
    public string? ContentType { get; init; }

    /// <summary>The <c>ETag</c> header, or null for none. The service sends it without quotes, so it is not a valid entity tag.</summary>
    public string? ETag { get; init; }

    /// <summary>The body.</summary>
    public ReadOnlyMemory<byte> Body { get; init; }

    /// <summary>The defect behind a response with status 500, for the log of the server. The body does not mention it.</summary>
    public Exception? Exception { get; init; }
}

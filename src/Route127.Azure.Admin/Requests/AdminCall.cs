using System.Buffers;
using System.Globalization;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>One request, and the ways to answer it.</summary>
/// <remarks>
/// Every body is written completely before there is a response. Writing can fail in the middle, and the client must not get a
/// part of an entry then.
/// </remarks>
internal sealed class AdminCall(
    AdminHttpRequest http, AdminTarget target, AdminRequest request, INamespaceManager namespaces, DateTimeOffset startedAt,
    DateTimeOffset now, Func<Guid> createId, NamespaceTier tier)
{
    /// <summary>What the service writes in an error when it names no system.</summary>
    public const string NoSystemTracker = "NoSystemTracker";

    /// <summary>The second full stop and the last space are in the recorded responses.</summary>
    private const string More = "To know more visit https://aka.ms/sbResourceMgrExceptions. . ";

    public string Method => http.Method;

    public bool IsUpdate => http.HasIfMatch;

    public ReadOnlyMemory<byte> Body => http.Body;

    /// <summary>The path without its first <c>/</c>, decoded.</summary>
    public string Path => target.Path;

    /// <summary>What the XML of a response repeats.</summary>
    public AdminRequest Request => request;

    public INamespaceManager Namespaces => namespaces;

    /// <summary>The tier of the namespace.</summary>
    public NamespaceTier Tier => tier;

    /// <summary>When the server started, on the clock of the broker.</summary>
    public DateTimeOffset StartedAt => startedAt;

    /// <summary>The time of the request on the clock of the broker.</summary>
    public DateTimeOffset Now => now;

    /// <summary>Whether the path is the given one. The fixed parts of paths have no case.</summary>
    public bool HasPath(string path) => string.Equals(Path, path, StringComparison.OrdinalIgnoreCase);

    /// <summary>Returns an entry.</summary>
    /// <param name="statusCode">The status.</param>
    /// <param name="updatedAt">The last change that the client learns about in the <c>ETag</c>, or null for no such header.</param>
    /// <param name="write">Writes the entry.</param>
    public AdminHttpResponse Entry(int statusCode, DateTimeOffset? updatedAt, Action<IBufferWriter<byte>> write) =>
        WithBody(statusCode, "application/atom+xml; type=entry; charset=utf-8", write, updatedAt);

    public AdminHttpResponse Feed(Action<IBufferWriter<byte>> write, DateTimeOffset? updatedAt = null) =>
        WithBody(200, "application/atom+xml; type=feed; charset=utf-8", write, updatedAt);

    /// <summary>Returns a page of a list, or an error when the client asked for an impossible one.</summary>
    /// <param name="list">Returns the entities, given how many to skip and the largest number to return.</param>
    /// <param name="write">Writes the feed.</param>
    /// <param name="updatedAt">The time for the <c>ETag</c>, or null for no such header.</param>
    /// <param name="ifEmpty">
    /// Called when the page has no entities. Returns another response, for example because the parent does not exist, or null for
    /// an empty feed.
    /// </param>
    public AdminHttpResponse Page<T>(
        Func<int, int, IReadOnlyList<T>> list, Action<IBufferWriter<byte>, FeedPage, IReadOnlyList<T>> write,
        DateTimeOffset? updatedAt = null, Func<AdminHttpResponse?>? ifEmpty = null)
    {
        if (target.Skip is not { } skip || target.Top is not { } top)
        {
            return Error(400, "SubCode=40000. Bad Request. The values of $skip and $top must be numbers that are not negative. ");
        }

        var entities = list(skip, top);

        return (entities.Count == 0 ? ifEmpty?.Invoke() : null)
            ?? Feed(output => write(output, new FeedPage(skip, top, now), entities), updatedAt);
    }

    /// <summary>Returns the feed that stands for "not found" in the response to a <c>GET</c>.</summary>
    public AdminHttpResponse MissingEntity()
    {
        var id = createId();

        return Feed(output => NamespaceXml.WriteMissingEntity(output, id, now));
    }

    /// <summary>Returns the response to a delete.</summary>
    public static AdminHttpResponse Deleted(DateTimeOffset? updatedAt) => new() { StatusCode = 200, ETag = FormatETag(updatedAt) };

    /// <summary>Returns the response to a delete of something that does not exist.</summary>
    public AdminHttpResponse NothingToDelete() => Error(404, "No service is hosted at the specified address. ");

    /// <summary>Returns the response to a method that the path does not have, or to an unknown path.</summary>
    public AdminHttpResponse InvalidVerb() => Error(400, $"The specified HTTP verb ({Method}) is not valid. {More}");

    /// <summary>Translates a refusal of a create or an update.</summary>
    public AdminHttpResponse Refused(BrokerError error) => error.Code switch
    {
        BrokerErrorCode.EntityAlreadyExists => Error(
            409, $"SubCode=40900. Conflict. You're requesting an operation that isn't allowed in the resource's current state. {More}"),
        BrokerErrorCode.EntityNotFound => Error(404, $"SubCode=40400. Not Found. The Operation doesn't exist. {More}"),
        BrokerErrorCode.ForwardingTargetNotFound => Error(
            400, $"SubCode=40400. The auto forwarding destination entity doesn't exist. {More}"),
        BrokerErrorCode.QuotaExceeded => Error(403, $"SubCode=40300. {error.Detail}"),
        BrokerErrorCode.ServerBusy => Error(503, $"SubCode=50004. {error.Detail}"),
        BrokerErrorCode.InternalError => Failed(new InvalidOperationException(error.Detail)),

        // Never a 5xx: SDKs repeat such a request, and it would be refused again.
        _ => Error(400, $"SubCode=40000. {error.Detail}"),
    };

    /// <summary>Returns the response to a request that failed because of a defect.</summary>
    public AdminHttpResponse Failed(Exception exception) => Error(500, "SubCode=50000. Internal Server Error. ", exception);

    /// <summary>Returns an error.</summary>
    /// <param name="statusCode">The status.</param>
    /// <param name="text">The text before the tracking part.</param>
    /// <param name="exception">The defect behind the error, for the log of the server.</param>
    /// <param name="systemTracker">The system in the tracking part, or null for the host and path of the request.</param>
    public AdminHttpResponse Error(int statusCode, string text, Exception? exception = null, string? systemTracker = null)
    {
        var trackingId = $"{createId():D}_G0";
        systemTracker ??= Path.Length == 0 ? NoSystemTracker : $"{request.Host}:{Path}";

        return WithBody(
            statusCode, "application/xml; charset=utf-8",
            output => NamespaceXml.WriteError(output, statusCode, text, trackingId, systemTracker, now), exception: exception);
    }

    private static AdminHttpResponse WithBody(
        int statusCode, string contentType, Action<IBufferWriter<byte>> write, DateTimeOffset? updatedAt = null,
        Exception? exception = null)
    {
        var output = new ArrayBufferWriter<byte>();
        write(output);

        return new AdminHttpResponse
        {
            StatusCode = statusCode,
            ContentType = contentType,
            ETag = FormatETag(updatedAt),
            Body = output.WrittenMemory,
            Exception = exception,
        };
    }

    private static string? FormatETag(DateTimeOffset? updatedAt) => updatedAt?.UtcTicks.ToString(CultureInfo.InvariantCulture);
}

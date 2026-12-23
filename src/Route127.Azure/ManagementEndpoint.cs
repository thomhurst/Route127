using System.Buffers;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.Logging;
using Route127.Azure.Admin;
using Route127.Logging;

namespace Route127.Azure;

/// <summary>Passes HTTP requests to the management API, and writes its responses.</summary>
/// <remarks>It never reads or logs a header with a token, because the API accepts every client.</remarks>
internal sealed partial class ManagementEndpoint(AdminHandler handler, TimeProvider connectionTime, ILogger<ManagementEndpoint> logger)
{
    private const int FirstReadSize = 4 * 1024;

    /// <summary>Answers one request.</summary>
    public async Task HandleAsync(HttpContext context)
    {
        var started = connectionTime.GetTimestamp();
        var request = context.Request;
        // Only a PUT has a body that matters. Kestrel discards any other.
        var body = HttpMethods.IsPut(request.Method)
            ? await ReadBodyAsync(request.Body, context.RequestAborted).ConfigureAwait(false)
            : ReadOnlyMemory<byte>.Empty;
        var call = new AdminHttpRequest
        {
            Method = request.Method,
            Target = GetOriginForm(context.Features.GetRequiredFeature<IHttpRequestFeature>().RawTarget),
            Scheme = request.Scheme,
            Host = request.Host.HasValue ? request.Host.Value : $"localhost:{context.Connection.LocalPort}",
            HasIfMatch = request.Headers.IfMatch.Count > 0,
            Body = body ?? default,
        };
        var result = body is null ? handler.RefuseLargeBody(call) : handler.Handle(call);

        if (result.Exception is { } exception)
        {
            LogFailed(logger, exception, context.Connection.Id, call.Method, GetPath(call.Target));
        }

        if (logger.IsEnabled(LogLevel.Debug))
        {
            LogAnswered(
                logger, context.Connection.Id, call.Method, GetPath(call.Target), result.StatusCode,
                connectionTime.GetElapsedTime(started).TotalMilliseconds);
        }

        var response = context.Response;
        response.StatusCode = result.StatusCode;
        response.ContentType = result.ContentType;
        response.ContentLength = result.Body.Length;
        if (result.ETag is { } etag)
        {
            // As text, because GetTypedHeaders refuses a value without quotes.
            response.Headers.ETag = etag;
        }

        if (!result.Body.IsEmpty)
        {
            await response.Body.WriteAsync(result.Body, context.RequestAborted).ConfigureAwait(false);
        }
    }

    /// <summary>Returns the path and query of a target. A client that uses a proxy sends a whole URL, which RFC 9112 requires servers to accept.</summary>
    internal static string GetOriginForm(string target)
    {
        var authority = target.IndexOf("://", StringComparison.Ordinal) + 3;
        if (target is ['/', ..] || authority < 3)
        {
            return target;
        }

        var end = target.AsSpan(authority).IndexOfAny('/', '?');

        return end < 0 ? "/"
            : target[authority + end] == '/' ? target[(authority + end)..]
            : "/" + target[(authority + end)..];
    }

    /// <summary>Returns a target without its query, which is not logged because a client could put a signature there.</summary>
    private static string GetPath(string target) => target.IndexOf('?', StringComparison.Ordinal) is >= 0 and var end ? target[..end] : target;

    /// <summary>Returns the body, or null when it is larger than the API accepts.</summary>
    private static async Task<ReadOnlyMemory<byte>?> ReadBodyAsync(Stream body, CancellationToken cancellationToken)
    {
        // Grows with what has arrived, and not to the length that the client promises.
        var output = new ArrayBufferWriter<byte>();
        try
        {
            while (await body.ReadAsync(output.GetMemory(FirstReadSize), cancellationToken).ConfigureAwait(false) is var count and > 0)
            {
                output.Advance(count);
                if (output.WrittenCount > AdminHandler.MaxBodySize)
                {
                    return null;
                }
            }
        }
        catch (BadHttpRequestException exception) when (exception.StatusCode == StatusCodes.Status413PayloadTooLarge)
        {
            // Larger than Kestrel's own limit, which is higher. Up to that, Kestrel reads the rest, so the client gets the answer.
            return null;
        }

        return output.WrittenMemory;
    }

    [LoggerMessage(EventId = 8, Level = LogLevel.Error, Message = "Connection {ConnectionId}: the management API failed to answer {Method} {Path}.")]
    private static partial void LogFailed(ILogger logger, Exception exception, string connectionId, LogText method, LogText path);

    [LoggerMessage(EventId = 16, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: the management API answered {Method} {Path} with status {StatusCode} after {Milliseconds} ms.", SkipEnabledCheck = true)]
    private static partial void LogAnswered(
        ILogger logger, string connectionId, LogText method, LogText path, int statusCode, double milliseconds);
}

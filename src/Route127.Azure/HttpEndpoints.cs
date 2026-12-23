using Microsoft.AspNetCore.Http;

namespace Route127.Azure;

/// <summary>Chooses who answers a request that is not for a WebSocket.</summary>
/// <remarks>
/// Not with the routing of ASP.NET Core, because the name of an entity can contain <c>/</c> and must be read from the raw target.
/// </remarks>
/// <param name="readiness">What <c>/health</c> reports.</param>
/// <param name="management">Answers everything that is not for Route127 itself.</param>
/// <param name="certificatePem">The public part of the generated certificate, or null when there is none.</param>
internal sealed class HttpEndpoints(ReadinessState readiness, ManagementEndpoint management, string? certificatePem)
{
    /// <summary>Where clients get the generated certificate, to trust it.</summary>
    public const string CertificatePath = "/.route127/certificate.pem";

    /// <summary>Paths under this one belong to Route127, and never to an entity.</summary>
    private static readonly PathString OwnPath = "/.route127";

    public Task HandleAsync(HttpContext context)
    {
        var request = context.Request;
        var headers = context.Response.Headers;

        // The server holds only test data and checks no credentials, so any web page may use it.
        headers.AccessControlAllowOrigin = "*";
        headers.AccessControlExposeHeaders = "ETag";

        if (HttpMethods.IsOptions(request.Method))
        {
            headers.AccessControlAllowMethods = "GET, PUT, DELETE";
            // The wildcard does not include Authorization: https://fetch.spec.whatwg.org/#http-access-control-allow-headers
            headers.AccessControlAllowHeaders = "*, Authorization";
            context.Response.StatusCode = StatusCodes.Status204NoContent;
            return Task.CompletedTask;
        }

        if (HttpMethods.IsGet(request.Method)
            && request.Path.StartsWithSegments(HealthEndpoint.Path, StringComparison.OrdinalIgnoreCase, out var rest)
            && rest.Value is null or "" or "/")
        {
            return HealthEndpoint.WriteAsync(context, readiness);
        }

        if (request.Path.StartsWithSegments(OwnPath, StringComparison.OrdinalIgnoreCase))
        {
            if (certificatePem is not null
                && HttpMethods.IsGet(request.Method)
                && request.Path.Equals(CertificatePath, StringComparison.OrdinalIgnoreCase))
            {
                context.Response.ContentType = "application/x-pem-file";
                return context.Response.WriteAsync(certificatePem, context.RequestAborted);
            }

            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return Task.CompletedTask;
        }

        return management.HandleAsync(context);
    }
}

using System.Buffers;
using Microsoft.AspNetCore.Http;

namespace Route127.Azure;

/// <summary>
/// Answers <c>GET /health</c> with the bodies of Microsoft's emulator:
/// https://github.com/Azure/azure-service-bus-emulator-installer/blob/c2791685c540ac74a06416fa1280db2872f6ba17/ServiceBus-Emulator/Schema/HealthCheckApiSchema.md
/// </summary>
internal static class HealthEndpoint
{
    public const string Path = "/health";

    private static ReadOnlySpan<byte> HealthyBody =>
        """{"status":"healthy","message":"Service is healthy."}"""u8;

    private static ReadOnlySpan<byte> UnhealthyBody =>
        """{"status":"unhealthy","message":"Service not available. Please try after some time."}"""u8;

    public static async Task WriteAsync(HttpContext context, ReadinessState readiness)
    {
        Write(context.Response, readiness.IsReady);
        await context.Response.BodyWriter.FlushAsync(context.RequestAborted).ConfigureAwait(false);
    }

    private static void Write(HttpResponse response, bool isReady)
    {
        var body = isReady ? HealthyBody : UnhealthyBody;

        response.StatusCode = isReady ? StatusCodes.Status200OK : StatusCodes.Status503ServiceUnavailable;
        response.ContentType = "application/json; charset=utf-8";
        response.ContentLength = body.Length;
        response.BodyWriter.Write(body);
    }
}

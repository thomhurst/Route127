using System.Net;
using System.Net.WebSockets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Connections.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core.Features;
using Microsoft.Extensions.Logging;
using AmqpConnectionInfo = Route127.Amqp.Server.ConnectionInfo;

namespace Route127.Azure;

/// <summary>Runs AMQP connections over WebSockets.</summary>
/// <param name="amqp">Runs the connections, as it does those over TCP.</param>
/// <param name="connectionTime">The connection clock, not the broker clock.</param>
/// <param name="logger">Receives the refused connections.</param>
internal sealed partial class WebSocketEndpoint(AmqpConnectionHandler amqp, TimeProvider connectionTime, ILogger<WebSocketEndpoint> logger)
{
    /// <summary>
    /// The path that the SDKs use:
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpConnectionScope.cs#L38
    /// </summary>
    public const string Path = "/$servicebus/websocket";

    // A client can ask again as fast as it likes, so the warnings about refusals need a limit.
    private static readonly TimeSpan RefusalLogInterval = TimeSpan.FromMinutes(1);

    // Also the lock for the two fields below.
    private readonly Lock _refusalLock = new();
    private long? _lastRefusalLogged;
    private long _unloggedRefusals;

    /// <summary>Answers the requests to <see cref="Path"/>, and passes all others on.</summary>
    public void Use(IApplicationBuilder app)
    {
        // AMQP has its own idle time-out, so the WebSocket sends no pings.
        app.UseWebSockets(new WebSocketOptions { KeepAliveInterval = Timeout.InfiniteTimeSpan });
        app.Use(next => context => IsMatch(context.Request.Path) ? HandleAsync(context) : next(context));
    }

    private static bool IsMatch(PathString path) =>
        path.StartsWithSegments(Path, StringComparison.OrdinalIgnoreCase, out var rest) && rest.Value is null or "" or "/";

    private async Task HandleAsync(HttpContext context)
    {
        // A WebSocket needs HTTP/1.1: https://www.rfc-editor.org/rfc/rfc6455#section-4.2.1
        // Kestrel itself would also upgrade a request of HTTP/1.0.
        if (!context.WebSockets.IsWebSocketRequest || !HttpProtocol.IsHttp11(context.Request.Protocol))
        {
            await RefuseAsync(context, StatusCodes.Status400BadRequest, "This path accepts only WebSocket connections over HTTP/1.1.").ConfigureAwait(false);
            return;
        }

        if (!TryChooseSubprotocol(context.WebSockets.WebSocketRequestedProtocols, out var subprotocol))
        {
            await RefuseAsync(context, StatusCodes.Status400BadRequest, "The WebSocket subprotocol must be AMQPWSB10 or amqp.").ConfigureAwait(false);
            return;
        }

        // Kestrel also applies this rate after an upgrade. It would abort a client that stops reading for a while, which is
        // allowed over TCP: https://github.com/dotnet/aspnetcore/blob/release/10.0/src/Servers/Kestrel/Core/src/Internal/Http/Http1OutputProducer.cs
        if (context.Features.Get<IHttpMinResponseDataRateFeature>() is { } responseRate)
        {
            responseRate.MinDataRate = null;
        }

        WebSocket webSocket;
        try
        {
            webSocket = await context.WebSockets.AcceptWebSocketAsync(subprotocol).ConfigureAwait(false);
        }
        catch (InvalidOperationException) when (!context.Response.HasStarted)
        {
            // Kestrel throws this at its limit for upgraded connections. The other reasons were checked above.
            OnLimitReached(context.Connection.Id);
            context.Response.Clear();
            await RefuseAsync(context, StatusCodes.Status503ServiceUnavailable, "The server has reached its limit of WebSocket connections.").ConfigureAwait(false);
            return;
        }

        // The request must not end before the WebSocket has closed.
        await using var pipe = new WebSocketPipe(webSocket, connectionTime);
        // Kestrel requests this when the server stops.
        var closeRequested = context.Features.Get<IConnectionLifetimeNotificationFeature>()?.ConnectionClosedRequested ?? CancellationToken.None;
        var info = new AmqpConnectionInfo(context.Connection.Id, GetRemoteEndPoint(context.Connection), context.Request.IsHttps, IsWebSocket: true);
        await amqp.RunAsync(pipe, info, closeRequested).ConfigureAwait(false);
    }

    /// <summary>Logs the first refusal, and then at most one in each interval, with the number of those in between.</summary>
    private void OnLimitReached(string connectionId)
    {
        long unlogged;
        lock (_refusalLock)
        {
            if (_lastRefusalLogged is { } last && connectionTime.GetElapsedTime(last) < RefusalLogInterval)
            {
                _unloggedRefusals++;
                return;
            }

            _lastRefusalLogged = connectionTime.GetTimestamp();
            unlogged = _unloggedRefusals;
            _unloggedRefusals = 0;
        }

        LogLimitReached(logger, connectionId, unlogged);
    }

    /// <summary>Chooses the first subprotocol of the client that the server knows. A client may also ask for none.</summary>
    private static bool TryChooseSubprotocol(IList<string> requested, out string? subprotocol)
    {
        // The Java, Python and JavaScript clients use the first one, and the .NET client uses the second.
        subprotocol = requested.FirstOrDefault(name => name is "AMQPWSB10" or "amqp");
        return subprotocol is not null || requested.Count == 0;
    }

    private static string? GetRemoteEndPoint(ConnectionInfo connection) =>
        connection.RemoteIpAddress is { } address ? new IPEndPoint(address, connection.RemotePort).ToString() : null;

    private static Task RefuseAsync(HttpContext context, int status, string reason)
    {
        context.Response.StatusCode = status;
        context.Response.ContentType = "text/plain; charset=utf-8";
        return context.Response.WriteAsync(reason, context.RequestAborted);
    }

    [LoggerMessage(EventId = 9, Level = LogLevel.Warning, Message = "Refused the WebSocket of connection {ConnectionId}, because the server has reached its limit of WebSocket connections. Refusals since the last such warning, at most one a minute: {UnloggedRefusals}.")]
    private static partial void LogLimitReached(ILogger logger, string connectionId, long unloggedRefusals);
}

using Microsoft.AspNetCore.Connections;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.Logging;
using Route127.Logging;

namespace Route127.Azure.Tls;

/// <summary>
/// Limits the connections with TLS, from before their handshake until they end. Those that become WebSockets keep counting, unlike
/// for the limit that Kestrel has for each listener.
/// </summary>
/// <remarks>
/// OpenSSL keeps about 64 KB for each connection, also when it is idle. About half of that are two buffers that only
/// <c>SSL_MODE_RELEASE_BUFFERS</c> gives back, and .NET has no option for that mode. This memory is not part of the .NET heap, so
/// the memory budget cannot make room for it: garbage can fill the heap up to its limit whatever the budget is.
/// </remarks>
internal sealed partial class TlsConnectionLimit
{
    /// <summary>
    /// What one connection needs outside the .NET heap: the memory of OpenSSL, and a margin for the allocator and the kernel.
    /// docs/performance.md has the measurements.
    /// </summary>
    private const long BytesPerConnection = 80 * 1024;

    /// <summary>What the process needs outside the .NET heap without any connection.</summary>
    private const long OtherNativeBytes = 24 * 1024 * 1024;

    /// <summary>The least that <see cref="GetDefault"/> returns, so that TLS stays usable in a very small container.</summary>
    private const int Minimum = 100;

    // Our own choice, as for refused WebSockets.
    private const int WarningsPerMinute = 1;

    private readonly int _limit;
    private readonly TimeProvider _connectionTime;
    private readonly ILogger _logger;
    private readonly LogLimit _warnings = new(WarningsPerMinute);
    private int _connections;

    /// <summary>Creates a limit that no connection uses.</summary>
    /// <param name="limit">The most connections.</param>
    /// <param name="connectionTime">The connection clock, not the broker clock.</param>
    /// <param name="logger">Gets a warning when a connection is refused.</param>
    public TlsConnectionLimit(int limit, TimeProvider connectionTime, ILogger logger)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(limit);
        _limit = limit;
        _connectionTime = connectionTime;
        _logger = logger;
    }

    /// <summary>Returns how many connections fit beside a .NET heap that is full.</summary>
    /// <param name="availableBytes">
    /// The memory that is available to the heap. In a container with a memory limit that is 75% of the limit, so a third of it is
    /// left for everything else:
    /// https://learn.microsoft.com/dotnet/core/runtime-config/garbage-collector#heap-limit-percent
    /// </param>
    /// <param name="maximum">The most that this returns.</param>
    public static int GetDefault(long availableBytes, int maximum)
    {
        var fitting = (availableBytes / 3 - OtherNativeBytes) / BytesPerConnection;

        return (int)Math.Min(Math.Max(fitting, Minimum), maximum);
    }

    /// <summary>Closes connections above the limit at once. Must come before the middleware that does the handshake.</summary>
    public void Use(ListenOptions listener) => listener.Use(next => connection => RunAsync(connection, next));

    private async Task RunAsync(ConnectionContext connection, ConnectionDelegate next)
    {
        try
        {
            if (Interlocked.Increment(ref _connections) > _limit)
            {
                if (_warnings.TryTake(_connectionTime, out var unlogged))
                {
                    LogRefused(_logger, connection.ConnectionId, _limit, unlogged);
                }

                connection.Abort();
                return;
            }

            await next(connection).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref _connections);
        }
    }

    [LoggerMessage(EventId = 18, Level = LogLevel.Warning, Message = "Closed connection {ConnectionId}: there are already {Limit} connections with TLS, the most that fit in the memory of the server. Give the server more memory to allow more. Such warnings left out since the last one, at most one a minute: {UnloggedWarnings}.")]
    private static partial void LogRefused(ILogger logger, string connectionId, int limit, long unloggedWarnings);
}

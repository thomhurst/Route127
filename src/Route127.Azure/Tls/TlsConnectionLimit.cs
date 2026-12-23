using Microsoft.AspNetCore.Connections;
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

    /// <summary>The least that <see cref="GetFitting"/> returns, so that TLS stays usable in a very small container.</summary>
    private const int Minimum = 100;

    // https://learn.microsoft.com/dotnet/core/runtime-config/garbage-collector#high-memory-percent
    private const long DefaultHighMemoryPercentage = 90;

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

    /// <summary>Returns how many connections fit beside a full .NET heap, with the memory and the heap limit of this process.</summary>
    /// <param name="maximum">The most that this returns.</param>
    public static int GetDefault(int maximum)
    {
        var memory = GC.GetGCMemoryInfo();
        var percentage = GC.GetConfigurationVariables().TryGetValue("GCHighMemPercent", out var value) && value is long and > 0 and <= 100
            ? (long)value
            : DefaultHighMemoryPercentage;

        return GetFitting(
            GetMemoryBytes(memory.HighMemoryLoadThresholdBytes, percentage), memory.TotalAvailableMemoryBytes, maximum);
    }

    /// <summary>
    /// Returns the memory of the container, or of the machine without a limit. .NET reports only the threshold of a high load, which
    /// is a percentage of it, whatever the heap limit is.
    /// </summary>
    /// <param name="highLoadBytes">The threshold, which .NET rounds down.</param>
    /// <param name="percentage">The percentage of the memory that the threshold is.</param>
    public static long GetMemoryBytes(long highLoadBytes, long percentage) => (highLoadBytes * 100 + percentage - 1) / percentage;

    /// <summary>Returns how many connections fit beside a .NET heap that is full.</summary>
    /// <param name="memoryBytes">The memory of the container, or of the machine without a limit.</param>
    /// <param name="heapBytes">
    /// The most that the heap can use. By default that is 75% of the memory in a container with a limit, and all of it elsewhere:
    /// https://learn.microsoft.com/dotnet/core/runtime-config/garbage-collector#heap-limit-percent
    /// </param>
    /// <param name="maximum">The most that this returns.</param>
    public static int GetFitting(long memoryBytes, long heapBytes, int maximum)
    {
        // Without a limit for the heap, this leaves the same part as in a container.
        var outsideHeap = heapBytes < memoryBytes ? memoryBytes - heapBytes : memoryBytes / 4;
        var fitting = (outsideHeap - OtherNativeBytes) / BytesPerConnection;

        return (int)Math.Min(Math.Max(fitting, Minimum), maximum);
    }

    /// <summary>Closes connections above the limit at once. Must come before the middleware that does the handshake.</summary>
    public void Use(IConnectionBuilder listener) => listener.Use(next => connection => RunAsync(connection, next));

    private async Task RunAsync(ConnectionContext connection, ConnectionDelegate next)
    {
        if (!TryTake())
        {
            if (_warnings.TryTake(_connectionTime, out var unlogged))
            {
                LogRefused(_logger, connection.ConnectionId, _limit, unlogged);
            }

            connection.Abort();
            return;
        }

        try
        {
            await next(connection).ConfigureAwait(false);
        }
        finally
        {
            Interlocked.Decrement(ref _connections);
        }
    }

    // Never counts a refused connection, which could make the server refuse another one although there is room for it.
    private bool TryTake()
    {
        var current = Volatile.Read(ref _connections);
        while (current < _limit)
        {
            var seen = Interlocked.CompareExchange(ref _connections, current + 1, current);
            if (seen == current)
            {
                return true;
            }

            current = seen;
        }

        return false;
    }

    [LoggerMessage(EventId = 18, Level = LogLevel.Warning, Message = "Closed connection {ConnectionId}: there are already {Limit} connections with TLS, the most that fit in the memory of the server. Give the server more memory to allow more. Such warnings left out since the last one, at most one a minute: {UnloggedWarnings}.")]
    private static partial void LogRefused(ILogger logger, string connectionId, int limit, long unloggedWarnings);
}

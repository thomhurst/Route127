using Microsoft.Extensions.Logging;
using Route127.Logging;

namespace Route127.Azure.Protocol.Cbs;

/// <summary>The audiences for which one connection has sent a token, with their expiry times. Never the tokens.</summary>
/// <remarks>Thread-safe.</remarks>
internal sealed partial class ConnectionTokens(string connectionId, TimeProvider clock, ILogger logger) : IDisposable
{
    /// <summary>The limit of Service Bus.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-troubleshooting-guide</remarks>
    public const int MaxAudiences = 1000;

    /// <summary>When the timer fires again after there was no memory to remove tokens.</summary>
    internal static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(1);

    // A timer cannot wait for more than about 49 days. It is started again when it fires early.
    private static readonly TimeSpan MaxWait = TimeSpan.FromDays(40);

    private readonly Lock _lock = new();
    private readonly Dictionary<string, DateTime> _expiries = new(StringComparer.OrdinalIgnoreCase);
    private DateTime _nextCheck = DateTime.MaxValue;
    private ITimer? _timer;
    private bool _isDisposed;

    /// <summary>The number of audiences whose token has not expired.</summary>
    public int Count
    {
        get
        {
            lock (_lock)
            {
                return _expiries.Count;
            }
        }
    }

    /// <summary>Returns the expiry time, or null when the audience has no token that is still valid.</summary>
    public DateTime? GetExpiry(string audience)
    {
        lock (_lock)
        {
            return _expiries.TryGetValue(audience, out var expiry) ? expiry : null;
        }
    }

    /// <summary>Records a token, which replaces an earlier one for the same audience.</summary>
    /// <param name="audience">The audience.</param>
    /// <param name="expiry">The expiry time in UTC, or <see cref="DateTime.MaxValue"/> when it is unknown.</param>
    /// <returns>False when the connection has too many audiences.</returns>
    public bool TryRecord(string audience, DateTime expiry)
    {
        lock (_lock)
        {
            if (_expiries.Count >= MaxAudiences && !_expiries.ContainsKey(audience))
            {
                return false;
            }

            _expiries[audience] = expiry;
            if (expiry < _nextCheck)
            {
                Schedule(expiry);
            }

            return true;
        }
    }

    /// <summary>Forgets every token and stops the timer. Called when the connection has ended.</summary>
    public void Dispose()
    {
        lock (_lock)
        {
            // A callback of the timer that has already started then finds nothing.
            _isDisposed = true;
            _expiries.Clear();
            _timer?.Dispose();
        }
    }

    private void Schedule(DateTime time)
    {
        _nextCheck = time;

        // Rounded up, so that the timer does not fire just before the time.
        var milliseconds = Math.Ceiling((time - clock.GetUtcNow().UtcDateTime).TotalMilliseconds);
        var wait = TimeSpan.FromMilliseconds(Math.Clamp(milliseconds, 1, MaxWait.TotalMilliseconds));
        if (_timer is null)
        {
            _timer = clock.CreateTimer(
                static state => ((ConnectionTokens)state!).OnTimer(), this, wait, Timeout.InfiniteTimeSpan);
        }
        else
        {
            _timer.Change(wait, Timeout.InfiniteTimeSpan);
        }
    }

    private void OnTimer()
    {
        try
        {
            RemoveExpired();
        }
        catch (OutOfMemoryException exception)
        {
            // It would end the process. The tokens that are left are removed later.
            LogNotRemoved(logger, exception, connectionId);
            lock (_lock)
            {
                if (!_isDisposed)
                {
                    Schedule(clock.GetUtcNow().UtcDateTime + RetryDelay);
                }
            }
        }
    }

    private void RemoveExpired()
    {
        List<string>? expired = logger.IsEnabled(LogLevel.Debug) ? [] : null;
        lock (_lock)
        {
            var now = clock.GetUtcNow().UtcDateTime;
            var next = DateTime.MaxValue;
            foreach (var (audience, expiry) in _expiries)
            {
                if (expiry <= now)
                {
                    expired?.Add(audience);
                    _expiries.Remove(audience);
                }
                else if (expiry < next)
                {
                    next = expiry;
                }
            }

            _nextCheck = DateTime.MaxValue;
            if (next != DateTime.MaxValue)
            {
                Schedule(next);
            }
        }

        if (expired is not null)
        {
            foreach (var audience in expired)
            {
                LogExpired(logger, connectionId, audience);
            }
        }
    }

    [LoggerMessage(EventId = 18, Level = LogLevel.Error, Message = "Connection {ConnectionId}: there was no memory to remove its expired tokens. The server tries again in a second.")]
    private static partial void LogNotRemoved(ILogger logger, Exception exception, string connectionId);

    [LoggerMessage(EventId = 4, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: the token for {Audience} expired. Its links stay open.", SkipEnabledCheck = true)]
    private static partial void LogExpired(ILogger logger, string connectionId, LogAddress audience);
}

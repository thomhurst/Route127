using Microsoft.Extensions.Logging;

namespace Route127.Azure.Protocol.Cbs;

/// <summary>The audiences for which one connection has sent a token, with their expiry times. Never the tokens.</summary>
/// <remarks>
/// Thread-safe. The object must not refer to its <c>ConnectionInfo</c>, because <see cref="CbsNode"/> keeps it only as long
/// as that object lives.
/// </remarks>
internal sealed partial class ConnectionTokens(string connectionId, TimeProvider clock, ILogger logger)
{
    /// <summary>The limit of Service Bus.</summary>
    /// <remarks>https://learn.microsoft.com/en-us/azure/service-bus-messaging/service-bus-troubleshooting-guide</remarks>
    public const int MaxAudiences = 1000;

    // A timer cannot wait for more than about 49 days. It is started again when it fires early.
    private static readonly TimeSpan MaxWait = TimeSpan.FromDays(40);

    private readonly Lock _lock = new();
    private readonly Dictionary<string, DateTime> _expiries = new(StringComparer.OrdinalIgnoreCase);
    private DateTime _nextCheck = DateTime.MaxValue;
    private ITimer? _timer;

    /// <summary>Stops the timer. Nothing tells this layer that a connection has ended, only that its links have.</summary>
    ~ConnectionTokens() => _timer?.Dispose();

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

    private void Schedule(DateTime time)
    {
        _nextCheck = time;

        // Rounded up, so that the timer does not fire just before the time.
        var milliseconds = Math.Ceiling((time - clock.GetUtcNow().UtcDateTime).TotalMilliseconds);
        var wait = TimeSpan.FromMilliseconds(Math.Clamp(milliseconds, 1, MaxWait.TotalMilliseconds));
        if (_timer is null)
        {
            // The weak reference lets this object go when the connection has ended, however far away the expiry is.
            _timer = clock.CreateTimer(
                static state =>
                {
                    if (((WeakReference<ConnectionTokens>)state!).TryGetTarget(out var tokens))
                    {
                        tokens.RemoveExpired();
                    }
                },
                new WeakReference<ConnectionTokens>(this),
                wait,
                Timeout.InfiniteTimeSpan);
        }
        else
        {
            _timer.Change(wait, Timeout.InfiniteTimeSpan);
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
                LogExpired(logger, connectionId, ClientText.CleanName(audience));
            }
        }
    }

    [LoggerMessage(EventId = 4, Level = LogLevel.Debug, Message = "Connection {ConnectionId}: the token for {Audience} expired. Its links stay open.", SkipEnabledCheck = true)]
    private static partial void LogExpired(ILogger logger, string connectionId, string audience);
}

using Microsoft.Extensions.Logging;
using Route127.Logging;

namespace Route127.Azure.Broker;

/// <summary>Logs that messages of one entity are dead-lettered without their reason, because it could not be added.</summary>
/// <param name="path">The path of the entity.</param>
/// <param name="connectionClock">The connection clock.</param>
/// <param name="logger">Gets the events. Must not throw.</param>
/// <remarks>Any thread can use it. Called without a lock.</remarks>
internal sealed class ReasonLog(string path, TimeProvider connectionClock, ILogger logger)
{
    private readonly LogLimit _refusals = new(events: 1);

    /// <summary>
    /// The reason does not fit in the message. Clients can cause this for each message, so it is logged at most once in
    /// <see cref="LogLimit.Interval"/>.
    /// </summary>
    public void Refused(string? reason, BrokerErrorCode error)
    {
        if (_refusals.TryTake(connectionClock, out var unlogged))
        {
            BrokerLog.ReasonRefused(logger, reason, path, error, unlogged);
        }
    }

    /// <summary>Adding the reason threw an exception. That is a defect and not the work of a client, so each one is logged.</summary>
    public void Failed(Exception exception, string? reason) => BrokerLog.AddingReasonFailed(logger, exception, reason, path);
}

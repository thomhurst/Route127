using Microsoft.Extensions.Logging;
using Route127.Logging;

namespace Route127.Amqp.Server.Links;

/// <summary>
/// The log events about links. They have the address and the handle of a link, but not its name, because a name can contain a session
/// id.
/// </summary>
internal static partial class LinkLog
{
    public static void Attached(Link link, AmqpSession session) => Attached(
        session.Logger, session.Connection.ConnectionId, session.Window.Channel, link.Handle, link.Address, GetClientRole(link.Direction));

    /// <summary>Logs that the server refuses a link. The description can repeat the address, so it is left out when that has a query.</summary>
    public static void Refused(Link link, AmqpSession session, AmqpErrorInfo? error)
    {
        if (!session.Logger.IsEnabled(LogLevel.Debug))
        {
            return;
        }

        LogAddress address = link.Address;
        Refused(
            session.Logger, session.Connection.ConnectionId, session.Window.Channel, link.Handle, address, GetClientRole(link.Direction),
            error?.Condition, address.HasQuery ? LogAddress.HiddenText : error?.Description);
    }

    /// <summary>Logs that the server ends a link, with an error or without one.</summary>
    public static void Detached(Link link, AmqpSession session, AmqpErrorInfo? error)
    {
        if (error is { } value)
        {
            Detached(
                session.Logger, session.Connection.ConnectionId, session.Window.Channel, link.Handle, link.Address,
                GetClientRole(link.Direction), value.Condition, value.Description);
        }
        else
        {
            DetachedByServer(
                session.Logger, session.Connection.ConnectionId, session.Window.Channel, link.Handle, link.Address,
                GetClientRole(link.Direction));
        }
    }

    public static void DetachedByClient(Link link, AmqpSession session) => DetachedByClient(
        session.Logger, session.Connection.ConnectionId, session.Window.Channel, link.Handle, link.Address, GetClientRole(link.Direction));

    /// <summary>Logs a delivery that the server refuses for its size or its time. It is a warning, unless there were too many.</summary>
    public static void DeliveryRefused(AmqpSession session, uint handle, uint deliveryId, string reason)
    {
        var host = session.Host;
        if (host.DeliveryWarnings.TryTake(host.ConnectionClock, out var unlogged))
        {
            DeliveryRefused(session.Logger, session.Connection.ConnectionId, session.Window.Channel, handle, deliveryId, reason, unlogged);
        }
        else
        {
            DeliveryRefusedAgain(session.Logger, session.Connection.ConnectionId, session.Window.Channel, handle, deliveryId, reason);
        }
    }

    public static void DeliveryRefused(AmqpSession session, uint handle, uint deliveryId, AmqpErrorInfo error) =>
        DeliveryRefusedForMemory(
            session.Logger, session.Connection.ConnectionId, session.Window.Channel, handle, deliveryId, error.Condition, error.Description);

    /// <summary>Logs a delivery to the client. Called without a lock.</summary>
    [LoggerMessage(EventId = 23, Level = LogLevel.Trace, Message = "Connection {ConnectionId}, session {Channel}: sent delivery {DeliveryId} of {Size} bytes on link {Handle}.")]
    public static partial void Delivered(ILogger logger, string connectionId, ushort channel, uint handle, uint deliveryId, int size);

    private static string GetClientRole(LinkDirection direction) => direction == LinkDirection.Incoming ? "sender" : "receiver";

    [LoggerMessage(EventId = 14, Level = LogLevel.Debug, Message = "Connection {ConnectionId}, session {Channel}: link {Handle} attached to {Address} as {Role}.")]
    private static partial void Attached(ILogger logger, string connectionId, ushort channel, uint handle, LogAddress address, string role);

    [LoggerMessage(EventId = 15, Level = LogLevel.Debug, Message = "Connection {ConnectionId}, session {Channel}: link {Handle} to {Address} as {Role} refused with {Condition}: {Description}")]
    private static partial void Refused(
        ILogger logger, string connectionId, ushort channel, uint handle, LogAddress address, string role, string? condition, string? description);

    [LoggerMessage(EventId = 16, Level = LogLevel.Debug, Message = "Connection {ConnectionId}, session {Channel}: link {Handle} to {Address} as {Role} detached with {Condition}: {Description}")]
    private static partial void Detached(
        ILogger logger, string connectionId, ushort channel, uint handle, LogAddress address, string role, string condition, string? description);

    [LoggerMessage(EventId = 21, Level = LogLevel.Debug, Message = "Connection {ConnectionId}, session {Channel}: link {Handle} to {Address} as {Role} detached by the client.")]
    private static partial void DetachedByClient(
        ILogger logger, string connectionId, ushort channel, uint handle, LogAddress address, string role);

    [LoggerMessage(EventId = 22, Level = LogLevel.Debug, Message = "Connection {ConnectionId}, session {Channel}: link {Handle} to {Address} as {Role} detached by the server.")]
    private static partial void DetachedByServer(
        ILogger logger, string connectionId, ushort channel, uint handle, LogAddress address, string role);

    [LoggerMessage(EventId = 17, Level = LogLevel.Warning, Message = "Connection {ConnectionId}, session {Channel}: delivery {DeliveryId} on link {Handle} was refused. {Reason} Such warnings left out since the last one, at most 10 a minute: {UnloggedWarnings}.")]
    private static partial void DeliveryRefused(
        ILogger logger, string connectionId, ushort channel, uint handle, uint deliveryId, string reason, long unloggedWarnings);

    [LoggerMessage(EventId = 24, Level = LogLevel.Debug, Message = "Connection {ConnectionId}, session {Channel}: delivery {DeliveryId} on link {Handle} was refused. {Reason}")]
    private static partial void DeliveryRefusedAgain(
        ILogger logger, string connectionId, ushort channel, uint handle, uint deliveryId, string reason);

    // At debug level, because a client that sends fast can cause many.
    [LoggerMessage(EventId = 18, Level = LogLevel.Debug, Message = "Connection {ConnectionId}, session {Channel}: delivery {DeliveryId} on link {Handle} was refused with {Condition}: {Description}")]
    private static partial void DeliveryRefusedForMemory(
        ILogger logger, string connectionId, ushort channel, uint handle, uint deliveryId, string condition, string? description);
}

using Microsoft.Extensions.Logging;

namespace Route127.Amqp.Server.Links;

/// <summary>The log messages about links. Links are named by their handle, because a name can contain a session id.</summary>
internal static partial class LinkLog
{
    public static void Attached(AmqpSession session, uint handle, LinkDirection direction) =>
        Attached(session.Logger, session.Connection.ConnectionId, session.Window.Channel, handle, direction);

    public static void Refused(AmqpSession session, uint handle, AmqpErrorInfo? error) =>
        Refused(session.Logger, session.Connection.ConnectionId, session.Window.Channel, handle, error?.Condition, error?.Description);

    public static void Detached(AmqpSession session, uint handle, AmqpErrorInfo error) =>
        Detached(session.Logger, session.Connection.ConnectionId, session.Window.Channel, handle, error.Condition, error.Description);

    public static void DeliveryRefused(AmqpSession session, uint handle, uint deliveryId, string reason) =>
        DeliveryRefused(session.Logger, session.Connection.ConnectionId, session.Window.Channel, handle, deliveryId, reason);

    public static void DeliveryRefused(AmqpSession session, uint handle, uint deliveryId, AmqpErrorInfo error) =>
        DeliveryRefusedForMemory(
            session.Logger, session.Connection.ConnectionId, session.Window.Channel, handle, deliveryId, error.Condition, error.Description);

    [LoggerMessage(EventId = 14, Level = LogLevel.Debug, Message = "Connection {ConnectionId}, session {Channel}: link {Handle} attached ({Direction}).")]
    private static partial void Attached(ILogger logger, string connectionId, ushort channel, uint handle, LinkDirection direction);

    [LoggerMessage(EventId = 15, Level = LogLevel.Debug, Message = "Connection {ConnectionId}, session {Channel}: link {Handle} refused with {Condition}: {Description}")]
    private static partial void Refused(ILogger logger, string connectionId, ushort channel, uint handle, string? condition, string? description);

    [LoggerMessage(EventId = 16, Level = LogLevel.Debug, Message = "Connection {ConnectionId}, session {Channel}: link {Handle} detached with {Condition}: {Description}")]
    private static partial void Detached(ILogger logger, string connectionId, ushort channel, uint handle, string condition, string? description);

    [LoggerMessage(EventId = 17, Level = LogLevel.Warning, Message = "Connection {ConnectionId}, session {Channel}: delivery {DeliveryId} on link {Handle} was refused. {Reason}")]
    private static partial void DeliveryRefused(ILogger logger, string connectionId, ushort channel, uint handle, uint deliveryId, string reason);

    // At debug level, because a client that sends fast can cause many.
    [LoggerMessage(EventId = 18, Level = LogLevel.Debug, Message = "Connection {ConnectionId}, session {Channel}: delivery {DeliveryId} on link {Handle} was refused with {Condition}: {Description}")]
    private static partial void DeliveryRefusedForMemory(
        ILogger logger, string connectionId, ushort channel, uint handle, uint deliveryId, string condition, string? description);
}

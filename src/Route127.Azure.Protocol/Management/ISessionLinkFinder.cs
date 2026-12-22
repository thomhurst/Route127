using Route127.Amqp.Server;
using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>Finds the session lock of a link, for a <c>$management</c> request that names the link.</summary>
/// <remarks>Thread-safe. Requests of different connections overlap.</remarks>
internal interface ISessionLinkFinder
{
    /// <summary>
    /// Returns the lock of an open session link, or null when the connection has no such link to the entity. The lock need not
    /// be current, because the broker checks that.
    /// </summary>
    /// <remarks>Called by the read loop of the connection, so it must not block.</remarks>
    /// <param name="connection">The connection that sent the request. Links of other connections do not count.</param>
    /// <param name="entity">The entity that the request is for. Links to other entities do not count.</param>
    /// <param name="linkName">The UTF-8 name of the link. Valid only during the call.</param>
    ISessionLock? Find(ConnectionInfo connection, IMessageEntity entity, ReadOnlySpan<byte> linkName);
}

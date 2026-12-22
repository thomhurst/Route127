using Route127.Amqp.Server;

namespace Route127.Azure.Protocol.Errors;

/// <summary>A broker error in the form that the client gets.</summary>
/// <param name="Error">The condition and the text for a refused link, a rejected delivery or a detach.</param>
/// <param name="StatusCode">The status code for a <c>$management</c> response.</param>
/// <param name="TrackingId">The id in the text. Log it too, so that users can find the entry.</param>
internal readonly record struct MappedError(AmqpErrorInfo Error, int StatusCode, Guid TrackingId);

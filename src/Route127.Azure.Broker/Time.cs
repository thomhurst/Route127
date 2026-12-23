namespace Route127.Azure.Broker;

/// <summary>
/// The two clocks of one broker. Every use of time belongs to exactly one of them. A test can move the broker clock
/// without ending connections or waits.
/// </summary>
/// <param name="Broker">
/// For locks, time-to-live, scheduling, duplicate detection, auto-delete, transactions, and every timestamp that a client
/// sees on a message or entity.
/// </param>
/// <param name="Connection">For the time that a caller waits for a session, for retries of forwarded messages, and for trimming memory.</param>
public sealed record BrokerClocks(TimeProvider Broker, TimeProvider Connection);

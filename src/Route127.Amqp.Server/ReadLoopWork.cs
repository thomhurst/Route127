namespace Route127.Amqp.Server;

/// <summary>
/// Something that another thread leaves for the read loop. Whoever may need it allocates it early, while a failed allocation can
/// still be reported. Queueing it then needs no memory, because the queue is a chain through these objects.
/// </summary>
/// <param name="session">The session that ends when the work runs out of memory.</param>
internal abstract class ReadLoopWork(AmqpSession session)
{
    public AmqpSession Session { get; } = session;

    /// <summary>The work that was queued after this. Only for the queue of the connection.</summary>
    public ReadLoopWork? Next { get; set; }

    /// <summary>Does the work. Called by the read loop, once.</summary>
    public abstract void Run();
}

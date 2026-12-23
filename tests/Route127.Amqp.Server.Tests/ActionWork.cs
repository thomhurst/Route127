namespace Route127.Amqp.Server.Tests;

/// <summary>Runs an action of a test on the read loop.</summary>
internal sealed class ActionWork(AmqpSession session, Action action) : ReadLoopWork(session)
{
    public override void Run() => action();
}

internal static class ActionWorkExtensions
{
    public static void RunOnReadLoop(this AmqpSession session, Action action) => session.RunOnReadLoop(new ActionWork(session, action));
}

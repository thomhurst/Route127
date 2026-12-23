using System.Collections.Concurrent;

namespace Route127.Amqp.Server.Tests;

/// <summary>Accepts every link without an answer, and records what the session tells.</summary>
internal sealed class RecordingHandler(AmqpSession session) : ISessionHandler
{
    public AmqpSession Session { get; } = session;

    public ConcurrentQueue<RecordingLink> Links { get; } = new();

    public ConcurrentQueue<uint> Dispositions { get; } = new();

    /// <summary>Runs on the read loop for each attach.</summary>
    public Action<RecordingLink>? Attached { get; init; }

    /// <summary>Runs on the read loop for each disposition.</summary>
    public Action? Disposing { get; init; }

    public ILinkHandler OnAttach(in AmqpAttach attach)
    {
        var link = new RecordingLink(Session, attach.Handle);
        Links.Enqueue(link);
        Attached?.Invoke(link);
        return link;
    }

    public void OnDisposition(in AmqpDisposition disposition)
    {
        Disposing?.Invoke();
        Dispositions.Enqueue(disposition.First);
    }

    public void OnDispositionAfterEnd(in AmqpDisposition disposition)
    {
    }
}

internal sealed class RecordingLink(AmqpSession session, uint handle) : TransferQueue(session.Window, handle), ILinkHandler
{
    private int _transfers;

    public AmqpSession Owner { get; } = session;

    public ConcurrentQueue<string> Calls { get; } = new();

    public int Transfers => Volatile.Read(ref _transfers);

    /// <summary>The calls that end a link. There must be exactly one.</summary>
    public int EndCalls => Calls.Count(call => call is "detach" or "ended");

    /// <summary>Runs during each flow, transfer and detach, with the name of the frame.</summary>
    public Action<string>? Handling { get; set; }

    public Action? Ended { get; set; }

    public Action? Writable { get; set; }

    public void OnFlow(in AmqpFlow flow)
    {
        Handling?.Invoke("flow");
        Calls.Enqueue("flow");
    }

    public void OnTransfer(in AmqpTransfer transfer, ReadOnlySpan<byte> payload)
    {
        Handling?.Invoke("transfer");
        Interlocked.Increment(ref _transfers);
    }

    public void OnDetach(in AmqpDetach detach)
    {
        Handling?.Invoke("detach");
        Calls.Enqueue("detach");
    }

    public void OnSessionEnded()
    {
        Calls.Enqueue("ended");
        Ended?.Invoke();
    }

    protected internal override void OnWritable()
    {
        Calls.Enqueue("writable");
        Writable?.Invoke();
    }
}

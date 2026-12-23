using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;

namespace Route127.Amqp.Server;

/// <summary>One AMQP session. Checks and routes the frames of its channel, and sends frames for its links.</summary>
/// <remarks>
/// The read loop of the connection calls the methods that handle frames, and <see cref="End"/>. Any thread may use the
/// members that send.
/// </remarks>
internal sealed class AmqpSession
{
    /// <summary>The highest handle that we accept.</summary>
    public const uint MaxHandle = 4999;

    private readonly AmqpConnection _connection;
    private readonly ISessionHandler _handler;
    private Dictionary<uint, ILinkHandler>? _links;
    private uint? _highestHandle;
    private OutOfMemoryException? _memoryFailure;

    public AmqpSession(AmqpConnection connection, ushort channel, in AmqpBegin begin)
    {
        _connection = connection;
        HandleMax = GetHandleMax(begin);
        Window = new SessionWindow(channel, begin.NextOutgoingId, begin.IncomingWindow, connection.Memory.UnsettledOutgoing);
        _handler = connection.Host.CreateHandler(this);
        Host.OnSessionBegun();
    }

    /// <summary>Returns the highest handle that both sides accept in a session that the client begins.</summary>
    public static uint GetHandleMax(in AmqpBegin begin) => Math.Min(begin.HandleMax, MaxHandle);

    public ConnectionInfo Connection => _connection.Info;

    /// <inheritdoc cref="AmqpConnection.Host"/>
    public AmqpConnectionHost Host => _connection.Host;

    /// <inheritdoc cref="AmqpConnection.HostName"/>
    public string? HostName => _connection.HostName;

    public ConnectionOutbox Outbox => _connection.Outbox;

    /// <inheritdoc cref="AmqpConnection.Memory"/>
    public ConnectionMemory Memory => _connection.Memory;

    public ILogger Logger => _connection.Host.Logger;

    /// <inheritdoc cref="AmqpConnection.PendingAttaches"/>
    public int PendingAttaches
    {
        get => _connection.PendingAttaches;
        set => _connection.PendingAttaches = value;
    }

    public SessionWindow Window { get; }

    /// <summary>The number of links for which there is memory. For tests.</summary>
    internal int LinkCapacity => _links?.Capacity ?? 0;

    /// <summary>The highest handle that both sides accept.</summary>
    public uint HandleMax { get; }

    /// <summary>Whether we have ended the session. Frames are then ignored until the client's end frame arrives.</summary>
    public bool IsEnded { get; private set; }

    /// <summary>
    /// Sends a control frame. Does nothing after the session has ended. Returns false when the frame is larger than the client
    /// accepts.
    /// </summary>
    public bool TrySend<T>(scoped in T performative)
        where T : IAmqpPerformative, allows ref struct =>
        Outbox.TrySend(Window, performative);

    /// <summary>Runs work on the read loop, unless the connection has ended by then. Called on any thread. Needs no memory.</summary>
    public void RunOnReadLoop(ReadLoopWork work) => _connection.RunOnReadLoop(work);

    /// <summary>
    /// Has the read loop end the session, because a link had no memory for something that the client waits for. Called on any thread,
    /// also under a lock. Needs no memory.
    /// </summary>
    public void OnOutOfMemory(OutOfMemoryException exception)
    {
        Volatile.Write(ref _memoryFailure, exception);
        _connection.OnSessionOutOfMemory();
    }

    /// <summary>Returns what <see cref="OnOutOfMemory"/> has reported since the last call, or null. Called by the read loop.</summary>
    public OutOfMemoryException? TakeMemoryFailure() => Interlocked.Exchange(ref _memoryFailure, null);

    /// <summary>Logs an exception that a link endpoint or its resolver has thrown.</summary>
    public void OnHandlerFailed(Exception exception) => _connection.OnHandlerFailed(exception);

    /// <summary>Ends the session. All links are told, and then the client gets the end frame, with the error if there is one.</summary>
    /// <remarks>In this order, a client that has seen the frame can use at once what the links held, also on another connection.</remarks>
    public void End(AmqpErrorInfo? error)
    {
        if (IsEnded)
        {
            return;
        }

        IsEnded = true;
        Host.OnSessionEnded();
        try
        {
            Outbox.StopSession(Window);
            _connection.OnSessionEnded(Window.Channel, error);
        }
        finally
        {
            EndLinks();
        }

        Outbox.SendEnd(Window, error);
    }

    public void OnAttach(ReadOnlySpan<byte> body)
    {
        var attach = AmqpAttach.Decode(body);
        if (attach.Handle > HandleMax)
        {
            // Part 2, section 2.7.2, requires this for the whole connection.
            _connection.CloseWithError(AmqpErrorConditions.FramingError, "The handle is above the agreed maximum.");
            return;
        }

        if (_links?.ContainsKey(attach.Handle) == true)
        {
            End(new AmqpErrorInfo(AmqpErrorConditions.HandleInUse, "The handle is already in use."));
            return;
        }

        if (_connection.LinkCount >= AmqpConnection.MaxLinks)
        {
            // Refusing only the link would not help: its handle stays in use until the client detaches.
            End(new AmqpErrorInfo(AmqpErrorConditions.ResourceLimitExceeded, "The connection has too many links."));
            return;
        }

        if (PendingAttaches >= AmqpConnection.MaxPendingAttaches)
        {
            End(new AmqpErrorInfo(AmqpErrorConditions.ResourceLimitExceeded, "The connection has too many links that wait to be opened."));
            return;
        }

        _highestHandle = Math.Max(attach.Handle, _highestHandle ?? 0);
        var link = _handler.OnAttach(attach);
        if (IsEnded)
        {
            // The handler has ended the session, before it knew about this link.
            EndLink(link);
            return;
        }

        try
        {
            (_links ??= []).Add(attach.Handle, link);
        }
        catch
        {
            // Nobody else knows the link.
            EndLink(link);
            throw;
        }

        _connection.LinkCount++;
    }

    public void OnFlow(ReadOnlySpan<byte> body)
    {
        var flow = AmqpFlow.Decode(body);
        Window.SetNextIncomingId(flow.NextOutgoingId);
        Outbox.UpdateWindow(Window, flow.NextIncomingId, flow.IncomingWindow);

        if (flow.Handle is { } handle)
        {
            if (TryFindLink(handle, out var link))
            {
                link.OnFlow(flow);
            }
        }
        else if (flow.Echo)
        {
            Outbox.SendFlow(Window, link: null);
        }
    }

    public void OnTransfer(ReadOnlySpan<byte> body)
    {
        var transfer = AmqpTransfer.Decode(body, out var payload);

        // The client may count differently or send beyond our window. Neither is an error: see docs/compatibility.md.
        Window.OnTransferReceived();
        if (!TryFindLink(transfer.Handle, out var link))
        {
            return;
        }

        link.OnTransfer(transfer, payload);
        if (Window.NeedsFlow)
        {
            Outbox.SendFlow(Window, link: null);
        }
    }

    public void OnDisposition(ReadOnlySpan<byte> body) => _handler.OnDisposition(AmqpDisposition.Decode(body));

    /// <summary>Handles a disposition that the client sent before it saw our end frame.</summary>
    public void OnDispositionAfterEnd(ReadOnlySpan<byte> body)
    {
        try
        {
            _handler.OnDispositionAfterEnd(AmqpDisposition.Decode(body));
        }
        catch (AmqpDecodeException)
        {
            // Every frame is ignored here, so an invalid one is no reason to close the connection.
        }
    }

    public void OnDetach(ReadOnlySpan<byte> body)
    {
        var detach = AmqpDetach.Decode(body);
        if (_links?.ContainsKey(detach.Handle) != true && detach.Handle <= _highestHandle)
        {
            // The Python SDK can detach a link twice. The second one must not end the other links of the session.
            return;
        }

        if (TryFindLink(detach.Handle, out var link))
        {
            var links = _links!;
            links.Remove(detach.Handle);
            _connection.LinkCount--;
            try
            {
                link.OnDetach(detach);
            }
            catch
            {
                // It may still hold something, and is no longer in the table.
                EndLink(link);
                throw;
            }

            LinkTable.Shrink(links);
        }
    }

    private bool TryFindLink(uint handle, [NotNullWhen(true)] out ILinkHandler? link)
    {
        link = null;
        if (_links?.TryGetValue(handle, out link) == true)
        {
            return true;
        }

        End(new AmqpErrorInfo(AmqpErrorConditions.UnattachedHandle, "The handle is not attached."));
        return false;
    }

    private void EndLinks()
    {
        if (_links is not { } links)
        {
            return;
        }

        _links = null;
        _connection.LinkCount -= links.Count;

        // Not through Values, which allocates.
        foreach (var (_, link) in links)
        {
            EndLink(link);
        }
    }

    // Each link must be told, whatever happens to the others.
    private void EndLink(ILinkHandler link)
    {
        try
        {
            link.OnSessionEnded();
        }
        catch (Exception exception)
        {
            _connection.OnHandlerFailed(exception);
        }
    }
}

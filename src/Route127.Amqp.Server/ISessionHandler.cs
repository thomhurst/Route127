namespace Route127.Amqp.Server;

/// <summary>Handles the links of one AMQP session.</summary>
/// <remarks>
/// The read loop of the connection makes all calls, so they never overlap and must not block. The spans are valid only
/// during the call. An <see cref="AmqpDecodeException"/> closes the connection with a decode error.
/// </remarks>
internal interface ISessionHandler
{
    /// <summary>
    /// Handles a request to open a link. The session has already checked and reserved the handle, and keeps the result until
    /// the client detaches or the session ends.
    /// </summary>
    ILinkHandler OnAttach(in AmqpAttach attach);

    /// <summary>Handles a disposition. Its range can cover deliveries of several links, and any other id.</summary>
    void OnDisposition(in AmqpDisposition disposition);

    /// <summary>
    /// Handles a disposition that arrives after we have ended the session, and before the client's end frame. It settles nothing, but
    /// a transaction that it belongs to must not commit.
    /// </summary>
    void OnDispositionAfterEnd(in AmqpDisposition disposition);
}

/// <summary>Handles what a client sends for one link. The rules of <see cref="ISessionHandler"/> apply.</summary>
internal interface ILinkHandler
{
    /// <summary>Handles a flow frame for the link. The session has already applied its session fields.</summary>
    /// <remarks>When the frame asks for an echo, the link has to answer.</remarks>
    void OnFlow(in AmqpFlow flow);

    /// <summary>Handles one transfer frame. The session has already counted it.</summary>
    void OnTransfer(in AmqpTransfer transfer, ReadOnlySpan<byte> payload);

    /// <summary>
    /// Handles the client's detach, which is a request or the answer to ours. It is the last call for the link. The client may
    /// use the handle again after it.
    /// </summary>
    void OnDetach(in AmqpDetach detach);

    /// <summary>
    /// Tells that the session or the connection has ended before the client detached. It is the last call for the link, and
    /// nothing can be sent any more.
    /// </summary>
    void OnSessionEnded();
}

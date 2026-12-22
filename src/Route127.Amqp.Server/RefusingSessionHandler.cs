namespace Route127.Amqp.Server;

/// <summary>Refuses every link, until the engine has links.</summary>
internal sealed class RefusingSessionHandler(AmqpSession session) : ISessionHandler
{
    public ILinkHandler OnAttach(in AmqpAttach attach)
    {
        // The terminus on our side is null. That tells the client to wait for the detach that follows (part 2, section 2.6.3).
        var isSent = session.TrySend(new AmqpAttach
        {
            Name = attach.Name,
            Handle = attach.Handle,
            IsReceiver = !attach.IsReceiver,
            SenderSettleMode = attach.SenderSettleMode,
            ReceiverSettleMode = attach.ReceiverSettleMode,
            Source = attach.IsReceiver ? default : attach.Source,
            Target = attach.IsReceiver ? attach.Target : default,
            InitialDeliveryCount = attach.IsReceiver ? 0 : null,
        });
        if (isSent)
        {
            session.TrySend(new ErrorFrame(
                AmqpDescriptor.Detach,
                new AmqpErrorInfo(AmqpErrorConditions.NotImplemented, "Links are not implemented yet."),
                attach.Handle));
        }
        else
        {
            session.End(new AmqpErrorInfo(
                AmqpErrorConditions.FrameSizeTooSmall, "The answer to the attach is larger than the client's maximum frame size."));
        }

        return RefusedLink.Instance;
    }

    public void OnDisposition(in AmqpDisposition disposition)
    {
        // There are no deliveries.
    }

    /// <summary>Ignores what the client sent before it saw the refusal.</summary>
    private sealed class RefusedLink : ILinkHandler
    {
        public static readonly RefusedLink Instance = new();

        public void OnFlow(in AmqpFlow flow)
        {
        }

        public void OnTransfer(in AmqpTransfer transfer, ReadOnlySpan<byte> payload)
        {
        }

        public void OnDetach(in AmqpDetach detach)
        {
        }

        public void OnSessionEnded()
        {
        }
    }
}

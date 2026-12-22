using Route127.Amqp.Server;

namespace Route127.Testing;

/// <summary>Answers every attach with a configured result, optionally after a delay on the given clock.</summary>
public sealed class FakeLinkEndpointResolver(
    Func<AttachContext, LinkAttachResult> answer, TimeSpan delay = default, TimeProvider? clock = null) : ILinkEndpointResolver
{
    private readonly Recording<AttachContext> _attaches = new();

    /// <summary>The requests, including those that were cancelled during the delay.</summary>
    public IReadOnlyList<AttachContext> Attaches => _attaches.ToSnapshot();

    public static FakeLinkEndpointResolver Accepting(IIncomingLink link) => new(_ => new LinkAttachResult { Incoming = link });

    public static FakeLinkEndpointResolver Accepting(IOutgoingLink link) => new(_ => new LinkAttachResult { Outgoing = link });

    public static FakeLinkEndpointResolver Refusing(AmqpErrorInfo error) => new(_ => new LinkAttachResult { Refusal = error });

    public async ValueTask<LinkAttachResult> AttachAsync(AttachContext context, CancellationToken ct)
    {
        _attaches.Add(context);
        ct.ThrowIfCancellationRequested();
        if (delay > TimeSpan.Zero)
        {
            await Task.Delay(delay, clock ?? TimeProvider.System, ct).ConfigureAwait(false);
        }

        return answer(context);
    }
}

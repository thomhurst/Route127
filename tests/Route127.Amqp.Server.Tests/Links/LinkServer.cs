using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.Logging;
using Route127.Amqp.Server.Links;
using Route127.Testing;

namespace Route127.Amqp.Server.Tests.Links;

/// <summary>Accepts every link with an endpoint that a test can control, over a connection with a session on channel 0.</summary>
internal sealed class LinkServer : ILinkEndpointResolver
{
    private readonly ConcurrentQueue<AttachContext> _attaches = new();

    /// <summary>The credit that an incoming link grants during the attach.</summary>
    public uint Credit { get; init; } = 100;

    public ulong MaxMessageSize { get; init; } = 1_000_000;

    public bool IgnoresMemoryBudget { get; init; }

    /// <summary>Counts the messages of every link.</summary>
    public ILinkObserver? Observer { get; init; }

    /// <summary>The budget of the server. Two servers with the same one act like two connections of one server.</summary>
    public FakeMemoryBudget Memory { get; init; } = new();

    /// <summary>Replaces the thread pool for the wakes of the read loop.</summary>
    public Func<IThreadPoolWorkItem, bool>? WakeQueue { get; init; }

    /// <summary>Replaces the answer to an attach.</summary>
    public Func<AttachContext, CancellationToken, ValueTask<LinkAttachResult>>? Answer { get; init; }

    /// <summary>Whether incoming links accept each message at once.</summary>
    public bool AcceptsAtOnce { get; init; } = true;

    /// <summary>The endpoints in the order of their attaches.</summary>
    public ConcurrentQueue<Inbox> Inboxes { get; } = new();

    public ConcurrentQueue<Feed> Feeds { get; } = new();

    /// <summary>The sessions in the order in which they began.</summary>
    public ConcurrentQueue<AmqpSession> Sessions { get; } = new();

    /// <summary>The transaction ids of the settlements that no endpoint got, in hexadecimal.</summary>
    public ConcurrentQueue<string> LostSettlements { get; } = new();

    public AttachContext[] Attaches => [.. _attaches];

    public TestConnection Connection { get; private set; } = null!;

    public FrameStream Received => Connection.Received;

    public async Task<LinkServer> BeginAsync(byte[]? begin = null, byte[]? open = null, ILogger? logger = null)
    {
        Connection = await TestConnection.OpenAsync(CreateHandler, open: open, logger: logger, memory: Memory, wakeQueue: WakeQueue);
        await Connection.SendAsync(begin ?? Frames.Begin());
        await Received.ReadAsync(AmqpDescriptor.Begin);
        return this;
    }

    /// <summary>Opens a link on which the client sends, and reads the reply and the first credit.</summary>
    public async Task<Inbox> OpenSenderAsync(uint handle, string? name = null)
    {
        await Connection.SendAsync(Frames.Attach(handle, name: name ?? $"sender-{handle}"));
        await Received.ReadAsync(AmqpDescriptor.Attach);
        if (Credit > 0)
        {
            await Received.ReadAsync(AmqpDescriptor.Flow);
        }

        return Inboxes.Last();
    }

    /// <summary>Opens a link on which the client receives, and reads the reply.</summary>
    public async Task<Feed> OpenReceiverAsync(uint handle, string? name = null)
    {
        await Connection.SendAsync(Frames.Attach(handle, isReceiver: true, name: name ?? $"receiver-{handle}"));
        await Received.ReadAsync(AmqpDescriptor.Attach);
        return Feeds.Last();
    }

    /// <summary>Waits until the resolver has seen a number of attaches.</summary>
    public Task ExpectAttachesAsync(int count) => Eventually.IsTrueAsync(() => _attaches.Count == count);

    public Task SendAsync(params byte[][] frames) => Connection.SendAsync(frames);

    /// <summary>Checks that the server has sent nothing else, and that the session is still there.</summary>
    public Task ExpectNothingElseAsync() => Connection.SynchronizeAsync();

    /// <summary>Reads up to and including the next flow frame, and returns the codes of the frames.</summary>
    public async Task<List<ulong>> ReadUntilFlowAsync()
    {
        var codes = new List<ulong>();
        do
        {
            codes.Add((await Received.ReadAsync()).Code);
        }
        while (codes[^1] != AmqpDescriptor.Flow);

        return codes;
    }

    public LinkAttachResult Accept(AttachContext context)
    {
        if (context.Direction == LinkDirection.Outgoing)
        {
            var feed = new Feed(context.Link);
            Feeds.Enqueue(feed);
            return new LinkAttachResult { Outgoing = feed, Observer = Observer };
        }

        if (Credit > 0)
        {
            context.Link.GrantCredit(Credit);
        }

        var inbox = new Inbox(context.Link) { AcceptsAtOnce = AcceptsAtOnce };
        Inboxes.Enqueue(inbox);
        return new LinkAttachResult
        {
            Incoming = inbox, MaxMessageSize = MaxMessageSize, IgnoresMemoryBudget = IgnoresMemoryBudget, Observer = Observer,
        };
    }

    public ValueTask<LinkAttachResult> AttachAsync(AttachContext context, CancellationToken ct)
    {
        _attaches.Enqueue(context);
        return Answer?.Invoke(context, ct) ?? new(Accept(context));
    }

    public void OnSettlementLost(ConnectionInfo connection, ReadOnlySpan<byte> transactionId) =>
        LostSettlements.Enqueue(Convert.ToHexString(transactionId));

    private LinkRegistry CreateHandler(AmqpSession session)
    {
        Sessions.Enqueue(session);
        return new LinkRegistry(session, this);
    }
}

/// <summary>The endpoint of a link on which the client sends.</summary>
internal sealed class Inbox(IAmqpLink link) : IIncomingLink
{
    private readonly RecordingIncomingLink _recording = new();

    public IAmqpLink Link { get; } = link;

    public bool AcceptsAtOnce { get; init; }

    /// <summary>Runs during each message, before the answer.</summary>
    public Action? Received { get; set; }

    public IReadOnlyList<RecordedMessage> Messages => _recording.Messages;

    /// <summary>The content of the messages as text.</summary>
    public string Texts => string.Join(' ', Messages.Select(message => Encoding.ASCII.GetString(message.Payload)));

    public int DetachedCalls => _recording.DetachedCalls;

    public void OnMessage(in IncomingDelivery delivery)
    {
        _recording.OnMessage(delivery);
        Received?.Invoke();
        if (AcceptsAtOnce)
        {
            Link.Settle(delivery.DeliveryId, new DeliveryOutcome { Kind = OutcomeKind.Accepted });
        }
    }

    public void OnDetached() => _recording.OnDetached();
}

/// <summary>The endpoint of a link on which the client receives. It sends what it has when the client gives credit.</summary>
internal sealed class Feed(IAmqpLink link) : IOutgoingLink
{
    private readonly RecordingOutgoingLink _recording = new();
    private readonly Lock _lock = new();
    private readonly Queue<(string Tag, byte[] Payload)> _messages = new();

    public IAmqpLink Link { get; } = link;

    /// <summary>Whether each disposition is answered at once with the same outcome.</summary>
    public bool SettlesAtOnce { get; set; } = true;

    /// <summary>Whether a drain request is answered at once.</summary>
    public bool DrainsAtOnce { get; set; } = true;

    /// <summary>Runs during each flow.</summary>
    public Action? Flowing { get; set; }

    /// <summary>Runs during each disposition, before the answer.</summary>
    public Action? Disposing { get; set; }

    /// <summary>Runs when the link has ended.</summary>
    public Action? Detached { get; set; }

    public IReadOnlyList<RecordedFlow> Flows => _recording.Flows;

    public IReadOnlyList<RecordedDisposition> Dispositions => _recording.Dispositions;

    public int WritableCalls => _recording.WritableCalls;

    public int DetachedCalls => _recording.DetachedCalls;

    /// <summary>Adds messages whose text is also their tag, and sends as many as possible.</summary>
    public void Add(params string[] texts)
    {
        lock (_lock)
        {
            foreach (var text in texts)
            {
                _messages.Enqueue((text, Encoding.ASCII.GetBytes(text)));
            }
        }

        Flush();
    }

    public void Add(string tag, byte[] payload)
    {
        lock (_lock)
        {
            _messages.Enqueue((tag, payload));
        }

        Flush();
    }

    public void OnFlow(uint credit, bool drain)
    {
        _recording.OnFlow(credit, drain);
        Flowing?.Invoke();
        Flush();
        if (drain && DrainsAtOnce)
        {
            Link.CompleteDrain();
        }
    }

    public void OnDisposition(uint deliveryId, ReadOnlySpan<byte> deliveryTag, in DeliveryOutcome outcome)
    {
        _recording.OnDisposition(deliveryId, deliveryTag, outcome);
        Disposing?.Invoke();
        if (SettlesAtOnce)
        {
            Link.Settle(deliveryId, new DeliveryOutcome { Kind = outcome.Kind, TransactionId = outcome.TransactionId });
        }
    }

    public void OnWritable()
    {
        _recording.OnWritable();
        Flush();
    }

    public void OnDetached()
    {
        _recording.OnDetached();
        Detached?.Invoke();
    }

    private void Flush()
    {
        lock (_lock)
        {
            while (_messages.TryPeek(out var message)
                && Link.TrySend(new LinkTransfer { DeliveryTag = Encoding.ASCII.GetBytes(message.Tag), Payload = message.Payload }))
            {
                _messages.Dequeue();
            }
        }
    }
}

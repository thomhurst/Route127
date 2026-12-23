using System.Collections.Concurrent;
using System.Threading.Channels;
using Route127.Bench.Load;

namespace Route127.Bench.Tests;

/// <summary>A target without a server, for testing the load tool itself.</summary>
internal sealed class InMemoryTarget : ILoadTarget
{
    private readonly ConcurrentDictionary<string, Channel<ReadOnlyMemory<byte>>> _entities = new();
    private int _sent;
    private int _held;
    private int _delivered;
    private int _enqueued;

    /// <summary>How many messages the queue for held messages got.</summary>
    public int Held => _held;

    /// <summary>How many messages the receivers have processed.</summary>
    public int Delivered => Volatile.Read(ref _delivered);

    /// <summary>How many messages the receivers have to process: every copy for every destination, without the lost ones.</summary>
    public int Enqueued => Volatile.Read(ref _enqueued);

    public string ClientType => "in-memory";

    /// <summary>Says for the number of a message whether to accept it and then lose it.</summary>
    public Func<int, bool> Drop { get; init; } = _ => false;

    /// <summary>Ends receiving with this error when it is cancelled.</summary>
    public Exception? ErrorOnStop { get; init; }

    /// <summary>The number of the message to deliver twice.</summary>
    public int? Duplicate { get; init; }

    /// <summary>Runs before each send, except to the queue for held messages.</summary>
    public Func<Task> BeforeSend { get; init; } = () => Task.CompletedTask;

    /// <summary>Runs before each send to the queue for held messages.</summary>
    public Func<Task> BeforeHeldSend { get; init; } = () => Task.CompletedTask;

    public Task<ILoadConnection> ConnectAsync(CancellationToken cancellationToken) => Task.FromResult<ILoadConnection>(new Connection(this));

    public bool IsUnsupported(Exception exception) => exception is NotSupportedException;

    /// <summary>The queues and topics that got a message, except the queue for held messages.</summary>
    public ConcurrentDictionary<string, int> SentTo { get; } = new();

    private Channel<ReadOnlyMemory<byte>> EntityOf(string entity, string? subscription) =>
        _entities.GetOrAdd($"{entity}/{subscription}", _ => Channel.CreateUnbounded<ReadOnlyMemory<byte>>());

    private sealed class Connection(InMemoryTarget target) : ILoadConnection
    {
        public async Task SendAsync(string entity, IReadOnlyList<LoadMessage> messages, CancellationToken cancellationToken)
        {
            if (entity == LoadOptions.HeldEntity)
            {
                await target.BeforeHeldSend();
                Interlocked.Add(ref target._held, messages.Count);
                return;
            }

            await target.BeforeSend();
            target.SentTo.AddOrUpdate(entity, messages.Count, (_, count) => count + messages.Count);
            var subscriptions = Preset.All.FirstOrDefault(preset => preset.DefaultEntity == entity)?.Subscriptions ?? 0;
            string?[] destinations = subscriptions == 0 ? [null] : [.. Enumerable.Range(0, subscriptions).Select(Preset.SubscriptionName)];
            foreach (var message in messages)
            {
                var number = Interlocked.Increment(ref target._sent);
                var copies = target.Drop(number) ? 0 : number == target.Duplicate ? 2 : 1;
                foreach (var destination in destinations)
                {
                    for (var copy = 0; copy < copies; copy++)
                    {
                        Interlocked.Increment(ref target._enqueued);
                        target.EntityOf(entity, destination).Writer.TryWrite(message.Body);
                    }
                }
            }
        }

        public async Task ReceiveAsync(ReceiveRequest request, Action<ReadOnlyMemory<byte>> onReceived, CancellationToken cancellationToken)
        {
            try
            {
                await foreach (var body in target.EntityOf(request.Entity, request.Subscription).Reader.ReadAllAsync(cancellationToken))
                {
                    onReceived(body);
                    Interlocked.Increment(ref target._delivered);
                }
            }
            catch (OperationCanceledException)
            {
                if (target.ErrorOnStop is not null)
                {
                    throw target.ErrorOnStop;
                }
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}

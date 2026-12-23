using System.Collections.Concurrent;
using System.IO.Pipelines;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp.Server;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.ProtocolTests;

/// <summary>An engine whose links normally lead to a <see cref="TestNode"/>, for clients that connect through memory.</summary>
internal sealed class ProtocolServer
{
    private readonly AmqpConnectionHost _host;
    private readonly ErrorLogger _logger = new();
    private int _connections;

    public ProtocolServer(TestNode? node = null)
        : this(node ??= new TestNode(), node)
    {
    }

    /// <summary>Uses other links than those of a <see cref="TestNode"/>, so <see cref="Node"/> stays empty.</summary>
    public ProtocolServer(ILinkEndpointResolver resolver)
        : this(resolver, new TestNode())
    {
    }

    private ProtocolServer(ILinkEndpointResolver resolver, TestNode node)
    {
        Node = node;
        _host = new AmqpConnectionHost(new AmqpServerIdentity("Test", "1.0"), resolver, Memory, Clock, _logger);
    }

    public TestNode Node { get; }

    public FakeMemoryBudget Memory { get; } = new();

    /// <summary>The connection clock. It stands still unless a test advances it.</summary>
    public FakeTimeProvider Clock { get; } = new();

    /// <summary>What the engine logged as a failure of its own. A client must not be able to cause one.</summary>
    public IReadOnlyCollection<string> InternalErrors => _logger.Errors;

    public ServerConnection Connect(PipeOptions? options = null)
    {
        var pair = new DuplexPipePair(options);
        return new ServerConnection(new ProtocolClient(pair.Client), RunAsync(pair.Server));
    }

    /// <summary>Runs the engine on a transport until the connection ends.</summary>
    public Task RunAsync(IDuplexPipe transport, CancellationToken ct = default) =>
        _host.RunAsync(transport, new ConnectionInfo($"c{Interlocked.Increment(ref _connections)}", null, IsTls: false, IsWebSocket: false), ct);

    private sealed class ErrorLogger : ILogger<AmqpConnectionHost>
    {
        public ConcurrentQueue<string> Errors { get; } = new();

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Error;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (IsEnabled(logLevel))
            {
                Errors.Enqueue($"{formatter(state, exception)} {exception}");
            }
        }
    }
}

/// <param name="Client">The client's end.</param>
/// <param name="Completion">The task of the engine for the connection.</param>
internal sealed record ServerConnection(ProtocolClient Client, Task Completion)
{
    /// <summary>Waits until the engine has finished with the connection. Fails when it throws.</summary>
    public Task WaitForEndAsync() => Completion.WaitAsync(TestWait.Limit);
}

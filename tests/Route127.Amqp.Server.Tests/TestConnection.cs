using System.IO.Pipelines;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Route127.Amqp.Server.Links;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.Server.Tests;

/// <summary>A client that sends and receives raw frames, connected to an engine through memory.</summary>
internal sealed class TestConnection
{
    /// <summary>
    /// How long a callback on the read loop waits for a frame that must not arrive before it returns. A correct engine always
    /// uses all of it. A frame that was queued too early arrives well within it.
    /// </summary>
    public static readonly TimeSpan EarlyFrameLimit = TimeSpan.FromSeconds(1);

    private static TimeSpan HangLimit => TestWait.Limit;

    private readonly CancellationTokenSource _shutdown = new();
    private readonly IDuplexPipe _client;

    public TestConnection(Func<AmqpSession, ISessionHandler>? createHandler = null, PipeOptions? pipeOptions = null, ILogger? logger = null, AmqpServerIdentity? identity = null,
        FakeMemoryBudget? memory = null, Func<IThreadPoolWorkItem, bool>? wakeQueue = null, Func<IThreadPoolWorkItem, bool>? writerQueue = null,
        PipeScheduler? readScheduler = null)
    {
        Memory = memory ?? new FakeMemoryBudget();
        var pair = new DuplexPipePair(pipeOptions, readScheduler is null ? null : new PipeOptions(readerScheduler: readScheduler));
        _client = pair.Client;
        Received = new FrameStream(_client.Input);
        Host = new AmqpConnectionHost(
            identity ?? new AmqpServerIdentity("Test", "1.2.3"), Memory, Clock, logger ?? NullLogger.Instance, createHandler ?? RefuseLinks)
        {
            WakeQueue = wakeQueue,
            WriterQueue = writerQueue,
        };
        Completion = Host.RunAsync(pair.Server, new ConnectionInfo("c1", null, IsTls: false, IsWebSocket: false), _shutdown.Token);
    }

    public AmqpConnectionHost Host { get; }

    public FakeTimeProvider Clock { get; } = new();

    public FakeMemoryBudget Memory { get; }

    /// <summary>Creates a session that refuses every link.</summary>
    public static ISessionHandler RefuseLinks(AmqpSession session) =>
        new LinkRegistry(session, FakeLinkEndpointResolver.Refusing(new AmqpErrorInfo("amqp:not-found", "No links.")));

    public FrameStream Received { get; }

    /// <summary>The task of the engine for this connection.</summary>
    public Task Completion { get; }

    /// <summary>Creates a connection on which AMQP is open, without SASL.</summary>
    public static async Task<TestConnection> OpenAsync(
        Func<AmqpSession, ISessionHandler>? createHandler = null, PipeOptions? pipeOptions = null, byte[]? open = null, ILogger? logger = null,
        FakeMemoryBudget? memory = null, Func<IThreadPoolWorkItem, bool>? wakeQueue = null, Func<IThreadPoolWorkItem, bool>? writerQueue = null,
        PipeScheduler? readScheduler = null)
    {
        var connection = new TestConnection(
            createHandler, pipeOptions, logger, memory: memory, wakeQueue: wakeQueue, writerQueue: writerQueue, readScheduler: readScheduler);
        await connection.SendAsync(Frames.AmqpHeader, open ?? Frames.Open());
        await connection.Received.ReadBytesAsync(8);
        await connection.Received.ReadAsync(AmqpDescriptor.Open);
        return connection;
    }

    /// <summary>Creates a connection with a session on channel 0.</summary>
    public static async Task<TestConnection> BeginAsync(
        Func<AmqpSession, ISessionHandler>? createHandler = null, PipeOptions? pipeOptions = null, byte[]? begin = null)
    {
        var connection = await OpenAsync(createHandler, pipeOptions);
        await connection.SendAsync(begin ?? Frames.Begin());
        await connection.Received.ReadAsync(AmqpDescriptor.Begin);
        return connection;
    }

    /// <summary>Sends everything in one write.</summary>
    public async Task SendAsync(params byte[][] parts) =>
        await _client.Output.WriteAsync(parts.SelectMany(part => part).ToArray()).AsTask().WaitAsync(HangLimit);

    public void Disconnect(Exception? error = null) => _client.Output.Complete(error);

    /// <summary>Stops reading, as a client does whose process has ended.</summary>
    public void StopReading() => _client.Input.Complete();

    public Task ShutDownAsync() => _shutdown.CancelAsync();

    /// <summary>Waits until the engine has finished. Fails when it throws.</summary>
    public Task WaitForCompletionAsync() => Completion.WaitAsync(HangLimit);

    /// <summary>Waits until the server has processed everything that was sent. Needs a session on channel 0.</summary>
    public async Task SynchronizeAsync()
    {
        await SendAsync(Frames.Flow(echo: true));
        await Received.ReadAsync(AmqpDescriptor.Flow);
    }

    public async Task<ReceivedFrame> ExpectCloseAsync(string condition)
    {
        var close = await Received.ReadAsync(AmqpDescriptor.Close);
        await Assert.That(close.Condition).IsEqualTo(condition);
        return close;
    }
}

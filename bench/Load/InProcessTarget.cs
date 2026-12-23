using System.Diagnostics.Metrics;
using System.Globalization;
using System.IO.Pipelines;
using Microsoft.Extensions.Logging.Abstractions;
using Route127.Amqp.Server;
using Route127.Azure.Broker;
using Route127.Azure.Filters;
using Route127.Azure.Protocol;
using Route127.Bench.Load.Raw;

namespace Route127.Bench.Load;

/// <summary>
/// Runs the AMQP engine and the broker in this process, and connects the raw client to them through pipes in memory. There
/// are no sockets and there is no Kestrel, so a profile of this process shows only the code of Route127 and the client.
/// </summary>
internal sealed class InProcessTarget : ILoadTarget
{
    /// <summary>The limit that Kestrel has for the bytes that wait for the server.</summary>
    private const int PauseAt = 1_024 * 1_024;

    private readonly ServiceBusLinkResolver _resolver;
    private readonly AmqpConnectionHost _engine;
    private int _connections;

    /// <summary>Creates a broker with queues that have the settings of the queue in <c>bench/Config.json</c>.</summary>
    public InProcessTarget(params IReadOnlyList<string> queues)
    {
        var clock = TimeProvider.System;
        var broker = new Broker(new BrokerClocks(clock, clock), new MessageRewriter(), new MessagePropertyReaderFactory(), new RuleCompiler());
        foreach (var queue in queues)
        {
            var created = broker.Namespace.CreateQueue(new QueueDescription(queue)
            {
                DefaultMessageTimeToLive = TimeSpan.FromHours(1),
                LockDuration = TimeSpan.FromMinutes(1),
                MaxDeliveryCount = 10,
            });
            if (!created.IsSuccess)
            {
                throw new InvalidOperationException($"Cannot create the queue {queue}: {created.Error.Detail ?? created.Error.Code.ToString()}");
            }
        }

        _resolver = new ServiceBusLinkResolver(
            broker, broker.Memory, clock, NullLoggerFactory.Instance, new MessageMetrics(new Meter("Route127.Azure")));
        _engine = new AmqpConnectionHost(new AmqpServerIdentity("Route127.Azure", "0.0.0"), _resolver, new EngineMemory(broker.Memory, clock), clock,
            NullLogger<AmqpConnectionHost>.Instance);
    }

    public string ClientType => ClientTypes.Raw;

    public bool ContainsServer => true;

    public async Task<ILoadConnection> ConnectAsync(CancellationToken cancellationToken)
    {
        var options = new PipeOptions(pauseWriterThreshold: PauseAt, resumeWriterThreshold: PauseAt / 2, useSynchronizationContext: false);
        var toServer = new Pipe(options);
        var toClient = new Pipe(options);
        var info = new ConnectionInfo(
            Interlocked.Increment(ref _connections).ToString(CultureInfo.InvariantCulture), RemoteEndPoint: null, IsTls: false, IsWebSocket: false);
        var server = Task.Run(() => RunServerAsync(new End(toServer.Reader, toClient.Writer), info), CancellationToken.None);

        var client = new End(toClient.Reader, toServer.Writer);
        return await RawConnection.OpenAsync(new RawTransport(client, CloseAsync), "in-process", cancellationToken);

        async ValueTask CloseAsync()
        {
            await client.Output.CompleteAsync();
            await client.Input.CompleteAsync();
            await server;
        }
    }

    public bool IsUnsupported(Exception exception) => RawAmqpException.IsUnsupported(exception);

    private async Task RunServerAsync(IDuplexPipe transport, ConnectionInfo info)
    {
        try
        {
            await _engine.RunAsync(transport, info, CancellationToken.None);
        }
        finally
        {
            _resolver.OnConnectionEnded(info);
        }
    }

    private sealed class End(PipeReader input, PipeWriter output) : IDuplexPipe
    {
        public PipeReader Input { get; } = input;

        public PipeWriter Output { get; } = output;
    }
}

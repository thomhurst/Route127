using System.IO.Pipelines;
using System.Net.Sockets;
using Azure.Messaging.ServiceBus;

namespace Route127.Bench.Load.Raw;

/// <summary>Uses the raw AMQP client over TCP.</summary>
internal sealed class RawTarget(string host, int port) : ILoadTarget
{
    private const int DefaultPort = 5672;

    /// <summary>The presets that the raw client can run.</summary>
    public static readonly IReadOnlyList<string> Presets = ["send-single", "receive-and-delete", "peek-lock-complete"];

    public string ClientType => ClientTypes.Raw;

    /// <summary>Reads only the endpoint, because Route127 accepts every key.</summary>
    public static RawTarget FromConnectionString(string connectionString)
    {
        var endpoint = ServiceBusConnectionStringProperties.Parse(connectionString).Endpoint
            ?? throw new InvalidOperationException("The connection string has no endpoint.");
        return new RawTarget(endpoint.Host, endpoint.Port > 0 ? endpoint.Port : DefaultPort);
    }

    public async Task<ILoadConnection> ConnectAsync(CancellationToken cancellationToken)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        try
        {
            await socket.ConnectAsync(host, port, cancellationToken);
        }
        catch (SocketException exception)
        {
            socket.Dispose();
            throw new IOException($"Cannot connect to {host}:{port}: {exception.Message}", exception);
        }
        catch
        {
            socket.Dispose();
            throw;
        }

        var stream = new NetworkStream(socket, ownsSocket: true);
        return await RawConnection.OpenAsync(new RawTransport(new StreamPipe(stream), stream.DisposeAsync), host, cancellationToken);
    }

    public bool IsUnsupported(Exception exception) => RawAmqpException.IsUnsupported(exception);

    private sealed class StreamPipe(Stream stream) : IDuplexPipe
    {
        public PipeReader Input { get; } = PipeReader.Create(stream, new StreamPipeReaderOptions(bufferSize: 64 * 1_024, leaveOpen: true));

        public PipeWriter Output { get; } = PipeWriter.Create(stream, new StreamPipeWriterOptions(leaveOpen: true));
    }
}

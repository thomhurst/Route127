using System.IO.Pipelines;
using System.Net;
using System.Net.Sockets;

namespace Route127.Amqp.ProtocolTests.Smoke;

/// <summary>The bytes of a TCP connection.</summary>
internal sealed class TcpTransport : IDuplexPipe, IDisposable
{
    // Only for a server that hangs. A busy machine can pause a server or a container for longer than ProtocolClient.Limit.
    private static readonly TimeSpan ClientLimit = TimeSpan.FromSeconds(60);

    private readonly NetworkStream _stream;

    public TcpTransport(Socket socket)
    {
        socket.NoDelay = true;
        _stream = new NetworkStream(socket, ownsSocket: true);
        Input = PipeReader.Create(_stream, new StreamPipeReaderOptions(leaveOpen: true));
        Output = PipeWriter.Create(_stream, new StreamPipeWriterOptions(leaveOpen: true));
    }

    public static async Task<TcpTransport> ConnectAsync(EndPoint endPoint, CancellationToken cancellationToken = default)
    {
        var socket = new Socket(SocketType.Stream, ProtocolType.Tcp);
        try
        {
            await socket.ConnectAsync(endPoint, cancellationToken);
        }
        catch
        {
            socket.Dispose();
            throw;
        }

        return new TcpTransport(socket);
    }

    public PipeReader Input { get; }

    public PipeWriter Output { get; }

    /// <summary>Creates a client on this connection for a server that runs as a whole, in this process or in a container.</summary>
    public ProtocolClient CreateClient() => new(this, limit: ClientLimit);

    public void Dispose() => _stream.Dispose();
}

using System.IO.Pipelines;
using System.Net.Sockets;

namespace Route127.Amqp.ProtocolTests.Smoke;

/// <summary>The bytes of a TCP connection.</summary>
internal sealed class TcpTransport : IDuplexPipe, IDisposable
{
    private readonly NetworkStream _stream;

    public TcpTransport(Socket socket)
    {
        socket.NoDelay = true;
        _stream = new NetworkStream(socket, ownsSocket: true);
        Input = PipeReader.Create(_stream, new StreamPipeReaderOptions(leaveOpen: true));
        Output = PipeWriter.Create(_stream, new StreamPipeWriterOptions(leaveOpen: true));
    }

    public PipeReader Input { get; }

    public PipeWriter Output { get; }

    public void Dispose() => _stream.Dispose();
}

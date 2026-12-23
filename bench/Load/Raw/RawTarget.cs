using System.IO.Pipelines;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using Azure.Messaging.ServiceBus;

namespace Route127.Bench.Load.Raw;

/// <summary>Uses the raw AMQP client over TCP, or over TLS without checking the certificate.</summary>
internal sealed class RawTarget(string host, int port, bool tls = false) : ILoadTarget
{
    private const int DefaultPort = 5672;

    /// <summary>The presets that the raw client can run.</summary>
    public static readonly IReadOnlyList<string> Presets = ["send-single", "receive-and-delete", "peek-lock-complete"];

    public string ClientType => ClientTypes.Raw;

    /// <summary>Reads only the endpoint, because Route127 accepts every key.</summary>
    public static RawTarget FromConnectionString(string connectionString, bool tls = false)
    {
        var endpoint = ServiceBusConnectionStringProperties.Parse(connectionString).Endpoint
            ?? throw new InvalidOperationException("The connection string has no endpoint.");
        return new RawTarget(endpoint.Host, endpoint.Port > 0 ? endpoint.Port : DefaultPort, tls);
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

        Stream stream = new NetworkStream(socket, ownsSocket: true);
        if (tls)
        {
            stream = await EncryptAsync(stream, cancellationToken);
        }

        return await RawConnection.OpenAsync(new RawTransport(new StreamPipe(stream), stream.DisposeAsync), host, cancellationToken);
    }

    public bool IsUnsupported(Exception exception) => RawAmqpException.IsUnsupported(exception);

    private async Task<Stream> EncryptAsync(Stream stream, CancellationToken cancellationToken)
    {
        var encrypted = new SslStream(stream);
        try
        {
            await encrypted.AuthenticateAsClientAsync(
                new SslClientAuthenticationOptions { TargetHost = host, RemoteCertificateValidationCallback = (_, _, _, _) => true },
                cancellationToken);
            return encrypted;
        }
        catch (Exception exception)
        {
            await encrypted.DisposeAsync();
            if (exception is AuthenticationException)
            {
                throw new IOException($"The TLS handshake with {host}:{port} failed: {exception.Message}", exception);
            }

            throw;
        }
    }

    private sealed class StreamPipe(Stream stream) : IDuplexPipe
    {
        public PipeReader Input { get; } = PipeReader.Create(stream, new StreamPipeReaderOptions(bufferSize: 64 * 1_024, leaveOpen: true));

        public PipeWriter Output { get; } = PipeWriter.Create(stream, new StreamPipeWriterOptions(leaveOpen: true));
    }
}

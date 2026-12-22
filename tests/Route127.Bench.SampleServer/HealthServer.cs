using System.Net;
using System.Net.Sockets;

namespace Route127.Bench.SampleServer;

/// <summary>Answers every request with status 200 and closes the connection.</summary>
internal static class HealthServer
{
    public static async Task RunAsync(IPAddress address, int port, CancellationToken cancellationToken)
    {
        using var listener = new TcpListener(address, port);
        listener.Start();
        while (true)
        {
            _ = AnswerAsync(await listener.AcceptTcpClientAsync(cancellationToken), cancellationToken);
        }
    }

    private static async Task AnswerAsync(TcpClient client, CancellationToken cancellationToken)
    {
        using (client)
        {
            try
            {
                var stream = client.GetStream();
                _ = await stream.ReadAsync(new byte[1_024], cancellationToken);
                await stream.WriteAsync("HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"u8.ToArray(), cancellationToken);
            }
            catch (IOException)
            {
                // The client has gone, which is not a concern of the server.
            }
        }
    }
}

using System.Net;
using System.Net.Sockets;

namespace Route127.Azure.Server;

/// <summary>
/// The <c>healthcheck</c> subcommand, which Docker runs because the image has no shell or curl. It uses a plain socket
/// to avoid the size and start-up cost of <c>HttpClient</c>.
/// </summary>
internal static class HealthCheckCommand
{
    public static readonly TimeSpan Timeout = TimeSpan.FromSeconds(2);

    /// <summary>Returns 0 when <c>GET /health</c> answers with status 200 within the time limit, and otherwise 1.</summary>
    public static async Task<int> RunAsync(int port, TimeSpan timeout)
    {
        using var timeoutSource = new CancellationTokenSource(timeout);

        try
        {
            using var client = new TcpClient(AddressFamily.InterNetwork);
            await client.ConnectAsync(IPAddress.Loopback, port, timeoutSource.Token);

            var stream = client.GetStream();
            await stream.WriteAsync("GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"u8.ToArray(), timeoutSource.Token);

            var statusLine = new byte["HTTP/1.1 200 "u8.Length];
            await stream.ReadExactlyAsync(statusLine, timeoutSource.Token);

            return statusLine.AsSpan().SequenceEqual("HTTP/1.1 200 "u8) ? 0 : 1;
        }
        catch (Exception exception) when (exception is SocketException or IOException or OperationCanceledException)
        {
            return 1;
        }
    }
}

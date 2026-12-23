using System.Diagnostics;
using System.Net.Sockets;
using System.Text;

namespace Route127.Bench.Common;

/// <summary>
/// Asks a server for <c>GET /health</c> with a plain socket. <c>HttpClient</c> would add its own start-up cost to the
/// first request, which is the one that the start-up measurements time.
/// </summary>
public static class HealthProbe
{
    public const int DefaultPort = 5300;

    /// <summary>
    /// How long a server may take to be ready. Only to end a run that hangs, because a busy machine can be slow. A slow
    /// start still gives a slow result.
    /// </summary>
    public static readonly TimeSpan ReadyLimit = TimeSpan.FromMinutes(5);

    /// <summary>
    /// A connection to a published port can be accepted by Docker before the server listens, and then hang. A short
    /// limit replaces it with a new attempt.
    /// </summary>
    private const int AttemptMilliseconds = 250;

    /// <summary>Tries until the server answers with status 200, and returns the timestamp of that answer.</summary>
    /// <exception cref="TimeoutException">The server was not ready within <paramref name="limit"/>.</exception>
    public static long WaitUntilReady(string host, int port, TimeSpan limit, CancellationToken cancellationToken)
    {
        var start = Stopwatch.GetTimestamp();
        while (!IsReady(host, port))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var elapsed = Stopwatch.GetElapsedTime(start);
            if (elapsed > limit)
            {
                throw new TimeoutException($"{host}:{port}/health did not return 200 within {limit.TotalSeconds:0} seconds.");
            }

            // A server that starts this fast is worth a busy wait. A slow one is not, and gets a coarser resolution.
            Thread.Sleep(elapsed < TimeSpan.FromMilliseconds(200) ? 0 : 1);
        }

        return Stopwatch.GetTimestamp();
    }

    private static bool IsReady(string host, int port)
    {
        try
        {
            using var client = new TcpClient(AddressFamily.InterNetwork)
            {
                NoDelay = true,
                SendTimeout = AttemptMilliseconds,
                ReceiveTimeout = AttemptMilliseconds,
            };
            client.Connect(host, port);
            client.Client.Send(Encoding.ASCII.GetBytes($"GET /health HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"));

            var response = new byte["HTTP/1.1 200".Length];
            var received = 0;
            while (received < response.Length)
            {
                var count = client.Client.Receive(response, received, response.Length - received, SocketFlags.None);
                if (count == 0)
                {
                    return false;
                }

                received += count;
            }

            return response.AsSpan(9).SequenceEqual("200"u8);
        }
        catch (SocketException)
        {
            return false;
        }
    }
}

using System.Net;
using System.Net.Sockets;

namespace Route127.Azure.Tests;

/// <summary>
/// Forwards TCP connections to a server and resets each one after a random number of bytes, until <see cref="Heal"/>.
/// The numbers come from a seed, so a failure can be repeated with roughly the same cuts.
/// </summary>
internal sealed class FaultyProxy : IAsyncDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly CancellationTokenSource _stop = new();
    private readonly int _serverPort;
    private readonly Random _random;
    private readonly int _minBytes;
    private readonly int _maxBytes;
    private readonly List<Task> _connections = [];
    private readonly Task _accept;
    private volatile bool _isHealed;
    private int _cuts;

    public FaultyProxy(int serverPort, int seed, int minBytes, int maxBytes)
    {
        _serverPort = serverPort;
        _random = new Random(seed);
        _minBytes = minBytes;
        _maxBytes = maxBytes;
        _listener.Start();
        Port = ((IPEndPoint)_listener.LocalEndpoint).Port;
        _accept = AcceptAsync();
    }

    public int Port { get; }

    /// <summary>The number of connections that the proxy has reset.</summary>
    public int Cuts => Volatile.Read(ref _cuts);

    /// <summary>Resets no more connections.</summary>
    public void Heal() => _isHealed = true;

    public async ValueTask DisposeAsync()
    {
        if (_stop.IsCancellationRequested)
        {
            return;
        }

        await _stop.CancelAsync();
        await _accept;
        await Task.WhenAll(_connections);
        _listener.Dispose();
        _stop.Dispose();
    }

    private async Task AcceptAsync()
    {
        try
        {
            while (true)
            {
                var client = await _listener.AcceptTcpClientAsync(_stop.Token);
                _connections.Add(ForwardAsync(client, _random.Next(_minBytes, _maxBytes)));
            }
        }
        catch (OperationCanceledException)
        {
            // The proxy is disposed.
        }
    }

    private async Task ForwardAsync(TcpClient client, int budget)
    {
        using var server = new TcpClient(AddressFamily.InterNetwork);
        using var cut = CancellationTokenSource.CreateLinkedTokenSource(_stop.Token);
        using (client)
        {
            try
            {
                await server.ConnectAsync(IPAddress.Loopback, _serverPort, cut.Token);
                client.NoDelay = server.NoDelay = true;

                var up = CopyAsync(client, server);
                var down = CopyAsync(server, client);
                await Task.WhenAny(up, down);
                await cut.CancelAsync();
                await Task.WhenAll(up, down);
            }
            catch (Exception exception) when (exception is IOException or SocketException or OperationCanceledException)
            {
                // One end closed the connection, or the proxy cut it.
            }

            // Without lingering, closing a socket resets the connection.
            client.LingerState = server.LingerState = new LingerOption(true, 0);
        }

        async Task CopyAsync(TcpClient from, TcpClient to)
        {
            var buffer = new byte[512];
            int count;
            while ((count = await from.GetStream().ReadAsync(buffer, cut.Token)) > 0)
            {
                var left = Interlocked.Add(ref budget, -count);
                if (left < 0 && !_isHealed)
                {
                    // Forwards a part, so that a cut also falls inside a frame.
                    await to.GetStream().WriteAsync(buffer.AsMemory(0, Math.Max(0, count + left)), cut.Token);
                    Interlocked.Increment(ref _cuts);
                    return;
                }

                await to.GetStream().WriteAsync(buffer.AsMemory(0, count), cut.Token);
            }
        }
    }
}

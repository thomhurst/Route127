using System.Net;
using System.Net.Sockets;
using Route127.Tests.Shared;

namespace Route127.Amqp.ProtocolTests.Smoke;

/// <summary>Runs the engine behind a TCP port that the operating system chooses.</summary>
internal sealed class TcpServer : IAsyncDisposable
{
    private readonly ProtocolServer _server = new();
    private readonly Socket _listener = new(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
    private readonly CancellationTokenSource _shutdown = new();
    private readonly List<TcpTransport> _clients = [];
    private readonly Task _accepting;

    public TcpServer()
    {
        _listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        _listener.Listen();
        _accepting = AcceptAsync();
    }

    public TestNode Node => _server.Node;

    public async Task<ProtocolClient> ConnectAsync()
    {
        var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
        await socket.ConnectAsync(_listener.LocalEndPoint!).WaitAsync(TestWait.Limit);
        var transport = new TcpTransport(socket);
        _clients.Add(transport);
        return new ProtocolClient(transport);
    }

    /// <summary>Cuts the TCP connection of the client that connected last.</summary>
    public void CutLastClient() => _clients[^1].Dispose();

    public async ValueTask DisposeAsync()
    {
        foreach (var client in _clients)
        {
            client.Dispose();
        }

        await _shutdown.CancelAsync();
        await _accepting.WaitAsync(TestWait.Limit);
        _listener.Dispose();
        await Assert.That(_server.InternalErrors).IsEmpty();
    }

    private async Task AcceptAsync()
    {
        var connections = new List<Task>();
        try
        {
            while (true)
            {
                connections.Add(RunAsync(await _listener.AcceptAsync(_shutdown.Token)));
            }
        }
        catch (OperationCanceledException)
        {
            await Task.WhenAll(connections);
        }
    }

    private async Task RunAsync(Socket socket)
    {
        using var transport = new TcpTransport(socket);
        await _server.RunAsync(transport);
    }
}

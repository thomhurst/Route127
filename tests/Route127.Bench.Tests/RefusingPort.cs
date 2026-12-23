using System.Net;
using System.Net.Sockets;

namespace Route127.Bench.Tests;

/// <summary>
/// A loopback port that refuses connections at once, and that no other process can take. It is the client's port of an
/// open connection. A socket that is only bound does not work: macOS ignores connection attempts to it, so they fail
/// after almost 8 seconds instead.
/// </summary>
internal sealed class RefusingPort : IDisposable
{
    private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
    private readonly Socket _client = new(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);

    public RefusingPort()
    {
        _listener.Start();
        _client.Connect(_listener.LocalEndpoint);
    }

    public int Port => ((IPEndPoint)_client.LocalEndPoint!).Port;

    public void Dispose()
    {
        _client.Dispose();
        _listener.Dispose();
    }
}

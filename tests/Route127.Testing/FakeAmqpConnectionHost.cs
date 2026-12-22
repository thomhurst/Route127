using System.IO.Pipelines;
using Route127.Amqp.Server;

namespace Route127.Testing;

/// <summary>Records connections and runs a delegate for each, to test a host without the engine.</summary>
public sealed class FakeAmqpConnectionHost(Func<IDuplexPipe, ConnectionInfo, CancellationToken, Task>? run = null) : IAmqpConnectionHost
{
    private readonly Recording<ConnectionInfo> _connections = new();

    public IReadOnlyList<ConnectionInfo> Connections => _connections.ToSnapshot();

    public Task RunAsync(IDuplexPipe transport, ConnectionInfo info, CancellationToken ct)
    {
        _connections.Add(info);

        return run?.Invoke(transport, info, ct) ?? Task.CompletedTask;
    }
}

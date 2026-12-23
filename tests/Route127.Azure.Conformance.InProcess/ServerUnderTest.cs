using System.Net;

namespace Route127.Azure.Conformance.Harness;

/// <summary>Starts the server that the tests share: here, one in this process, through the public API of the package.</summary>
internal sealed class ServerUnderTest : IServerUnderTest
{
    private readonly MemoryLog _log;
    private readonly Route127Server _server;

    private ServerUnderTest(Route127Server server, MemoryLog log)
    {
        _server = server;
        _log = log;
    }

    public string ConnectionString => _server.ConnectionString;

    public string AdministrationConnectionString => _server.AdministrationConnectionString;

    public DnsEndPoint AmqpEndPoint => new(IPAddress.Loopback.ToString(), _server.AmqpPort);

    /// <summary>The server needs nothing that could be missing.</summary>
    public static Task CheckAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public static async Task<IServerUnderTest> StartAsync()
    {
        var log = new MemoryLog();
        return new ServerUnderTest(await Route127Azure.StartAsync(options => options.LoggerFactory = log), log);
    }

    public Task<string> GetLogSinceAsync(DateTimeOffset since, CancellationToken cancellationToken) => Task.FromResult(_log.ReadSince(since));

    public Task WriteLogOnFailureAsync(TestContext test)
    {
        if (test.Execution.Result?.State is TestState.Failed or TestState.Timeout)
        {
            var log = _log.ReadSince(test.Execution.TestStart ?? DateTimeOffset.MinValue);
            test.Output.WriteLine($"Log of the server during this test, including lines from tests that ran at the same time:\n{log}");
        }

        return Task.CompletedTask;
    }

    public ValueTask DisposeAsync() => _server.DisposeAsync();
}

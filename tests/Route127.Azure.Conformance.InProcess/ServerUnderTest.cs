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

    public static async Task<IServerUnderTest> StartAsync(bool isPremium)
    {
        var log = new MemoryLog();
        var server = await Route127Azure.StartAsync(options =>
        {
            options.LoggerFactory = log;
            options.Tier = isPremium ? Route127Tier.Premium : Route127Tier.Standard;
        });

        return new ServerUnderTest(server, log);
    }

    public Task<string> GetLogSinceAsync(DateTimeOffset since, CancellationToken cancellationToken)
    {
        var log = _log.ReadSince(since, out var isComplete);

        // A test that looks for a connection could pass without a check when its lines are gone.
        return isComplete
            ? Task.FromResult(log)
            : throw new InvalidOperationException($"The log has dropped lines since {since:O}. Increase the capacity of {nameof(MemoryLog)}.");
    }

    public Task WriteLogOnFailureAsync(TestContext test)
    {
        if (test.Execution.Result?.State is TestState.Failed or TestState.Timeout)
        {
            var log = _log.ReadSince(test.Execution.TestStart ?? DateTimeOffset.MinValue, out var isComplete);
            test.Output.WriteLine($"Log of the server during this test, including lines from tests that ran at the same time{(isComplete ? "" : ", without the oldest lines")}:\n{log}");
        }

        return Task.CompletedTask;
    }

    public ValueTask DisposeAsync() => _server.DisposeAsync();
}

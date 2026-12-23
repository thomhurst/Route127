using System.Net;

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// The server behind <see cref="Route127Session"/>. Each project that compiles these tests has its own class
/// <c>ServerUnderTest</c>, which starts it with the static methods <c>CheckAsync</c> and <c>StartAsync</c>. That is the only
/// difference between them.
/// </summary>
internal interface IServerUnderTest : IAsyncDisposable
{
    /// <summary>For <c>ServiceBusClient</c>.</summary>
    string ConnectionString { get; }

    /// <summary>For <c>ServiceBusAdministrationClient</c>.</summary>
    string AdministrationConnectionString { get; }

    /// <summary>For raw frames, and as the target of a <see cref="FaultProxy"/>.</summary>
    DnsEndPoint AmqpEndPoint { get; }

    /// <summary>Returns the debug log since a moment on the clock of the tests, in a form that <see cref="ServerLog"/> can read.</summary>
    Task<string> GetLogSinceAsync(DateTimeOffset since, CancellationToken cancellationToken);

    /// <summary>Adds the log lines since the start of a test to its output, if it failed.</summary>
    Task WriteLogOnFailureAsync(TestContext test);
}

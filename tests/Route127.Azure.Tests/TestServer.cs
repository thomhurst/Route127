namespace Route127.Azure.Tests;

/// <summary>Starts servers that do not close a new connection because a busy machine delays its first bytes.</summary>
/// <remarks>
/// The server closes a connection that needs more than 10 seconds for its TLS handshake, or then to show its protocol. Most clients
/// in the tests do not retry. Only a test of these limits starts an <see cref="EmulatorServer"/> itself.
/// </remarks>
internal static class TestServer
{
    /// <summary>Longer than any test, so no test reaches it.</summary>
    public static readonly TimeSpan ConnectionLimit = TimeSpan.FromHours(1);

    /// <inheritdoc cref="EmulatorServer.StartAsync"/>
    public static Task<EmulatorServer> StartAsync(EmulatorServerOptions options, CancellationToken cancellationToken = default) =>
        EmulatorServer.StartAsync(WithLongLimits(options), cancellationToken);

    /// <inheritdoc cref="EmulatorServer.StartListenersAsync"/>
    public static Task<EmulatorServer> StartListenersAsync(EmulatorServerOptions options, CancellationToken cancellationToken = default) =>
        EmulatorServer.StartListenersAsync(WithLongLimits(options), cancellationToken);

    private static EmulatorServerOptions WithLongLimits(EmulatorServerOptions options) =>
        options with { ProtocolDetectionLimit = ConnectionLimit, TlsHandshakeLimit = ConnectionLimit };
}

using Route127.Bench.Load.Raw;

namespace Route127.Bench.Load;

/// <summary>The values of <c>--client</c>, which are also in the result file.</summary>
internal static class ClientTypes
{
    /// <summary>The official .NET SDK.</summary>
    public const string Sdk = "sdk";

    /// <summary>The small AMQP client of this tool.</summary>
    public const string Raw = "raw";

    /// <summary>Creates a target for a server that is reached over TCP.</summary>
    /// <param name="client">One of the values above.</param>
    /// <param name="connectionString">The server.</param>
    /// <param name="tls">Whether to use TLS, and accept every certificate. The connection string needs the port then.</param>
    public static ILoadTarget Create(string client, string connectionString, bool tls = false) =>
        client == Raw ? RawTarget.FromConnectionString(connectionString, tls) : new SdkTarget(connectionString, tls);
}

/// <summary>Something that messages can be sent through: a client and the way to a server.</summary>
internal interface ILoadTarget
{
    /// <summary>The name for the result file.</summary>
    string ClientType { get; }

    /// <summary>Whether the server runs in this process, so that the CPU time and memory of the tool include it.</summary>
    bool ContainsServer => false;

    /// <summary>Opens one connection. The run asks for one for each client.</summary>
    Task<ILoadConnection> ConnectAsync(CancellationToken cancellationToken);

    /// <summary>
    /// Says whether an error means that the server lacks a feature or an entity. Any other error is a failure of the
    /// server or the connection.
    /// </summary>
    bool IsUnsupported(Exception exception);
}

internal interface ILoadConnection : IAsyncDisposable
{
    /// <summary>Sends one operation and returns when the server has accepted all its messages.</summary>
    Task SendAsync(string entity, IReadOnlyList<LoadMessage> messages, CancellationToken cancellationToken);

    /// <summary>
    /// Receives until it is cancelled, and calls <paramref name="onReceived"/> with each body after the message is
    /// settled. The calls can be concurrent, and the memory can be reused after each of them.
    /// </summary>
    Task ReceiveAsync(ReceiveRequest request, Action<ReadOnlyMemory<byte>> onReceived, CancellationToken cancellationToken);
}

/// <param name="Subscription">Null for a queue.</param>
internal sealed record ReceiveRequest(string Entity, string? Subscription, ReceiveStyle Style, int Concurrency);

internal readonly record struct LoadMessage(ReadOnlyMemory<byte> Body, string? SessionId);

/// <summary>The target lacks something that the preset needs.</summary>
internal sealed class UnsupportedTargetException(string message, Exception? innerException = null) : Exception(message, innerException);

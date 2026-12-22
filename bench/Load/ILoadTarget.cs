namespace Route127.Bench.Load;

/// <summary>
/// Something that messages can be sent through. The SDK client is one. The raw AMQP client and the in-process engine
/// are to be added as others when the code that they need exists.
/// </summary>
internal interface ILoadTarget
{
    /// <summary>The name for the result file.</summary>
    string ClientType { get; }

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
    /// settled. The calls can be concurrent.
    /// </summary>
    Task ReceiveAsync(ReceiveRequest request, Action<ReadOnlyMemory<byte>> onReceived, CancellationToken cancellationToken);
}

/// <param name="Subscription">Null for a queue.</param>
internal sealed record ReceiveRequest(string Entity, string? Subscription, ReceiveStyle Style, int Concurrency);

internal readonly record struct LoadMessage(ReadOnlyMemory<byte> Body, string? SessionId);

/// <summary>The target lacks something that the preset needs.</summary>
internal sealed class UnsupportedTargetException(string message, Exception? innerException = null) : Exception(message, innerException);

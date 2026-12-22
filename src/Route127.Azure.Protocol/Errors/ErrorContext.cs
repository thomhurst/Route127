using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Errors;

/// <summary>What the caller knows about a failed operation. Everything is optional, and only used in the text.</summary>
/// <remarks>The names can come from the client unchanged. <see cref="ErrorMapper"/> makes them safe.</remarks>
internal readonly record struct ErrorContext
{
    /// <summary>The host name from the client's <c>open</c>.</summary>
    public string? Host { get; init; }

    /// <summary>The address of the entity, as the client asked for it.</summary>
    public string? EntityPath { get; init; }

    /// <summary>The kind of the entity.</summary>
    public EntityKind? EntityKind { get; init; }

    /// <summary>The session that the client asked for.</summary>
    public string? SessionId { get; init; }

    /// <summary>The size in bytes of the full entity or of the refused message.</summary>
    public long? Size { get; init; }

    /// <summary>The limit in bytes that <see cref="Size"/> exceeds.</summary>
    public long? MaxSize { get; init; }
}

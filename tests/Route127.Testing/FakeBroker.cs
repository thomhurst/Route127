using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using Route127.Azure.Broker;

namespace Route127.Testing;

/// <summary>A broker with the entities that a test adds. They are independent of <see cref="Namespace"/>.</summary>
public sealed class FakeBroker : IBroker
{
    private readonly ConcurrentDictionary<string, IMessageEntity> _entities = new(StringComparer.OrdinalIgnoreCase);

    public FakeNamespaceManager Namespace { get; } = new();

    public FakeTransactionManager Transactions { get; } = new();

    INamespaceManager IBroker.Namespace => Namespace;

    ITransactionManager IBroker.Transactions => Transactions;

    /// <summary>Adds an entity, or replaces the one with the same path, and returns it.</summary>
    public T Add<T>(T entity)
        where T : IMessageEntity
    {
        _entities[entity.Path] = entity;

        return entity;
    }

    /// <summary>Removes an entity, as if it had been deleted.</summary>
    public void Remove(string path) => _entities.TryRemove(path, out _);

    public bool TryGetEntity(string path, [NotNullWhen(true)] out IMessageEntity? entity) => _entities.TryGetValue(path, out entity);
}

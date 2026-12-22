using Route127.Azure.Broker;

namespace Route127.Azure.Filters;

/// <summary>The changes of one evaluation, and the message as it looks with them. There is at most one change for each property.</summary>
/// <remarks>Names that differ only in case are one property. The reader does not tell which spelling it found.</remarks>
internal sealed class ActionChanges(IMessagePropertyReader message) : IMessagePropertyReader
{
    // An action has few statements, so a search costs less than a dictionary.
    private readonly List<PropertyChange> _changes = [];

    /// <summary>The changes, in the order in which the properties were first changed.</summary>
    public IReadOnlyList<PropertyChange> Changes => _changes;

    /// <inheritdoc/>
    public bool TryGetSystem(string name, out PropertyValue value)
    {
        var index = Find(name, isSystem: true);
        if (index < 0)
        {
            return message.TryGetSystem(name, out value);
        }

        // Null clears a system property.
        value = _changes[index].Value;

        return value.Kind != PropertyValueKind.Null;
    }

    /// <inheritdoc/>
    public bool TryGetUser(string name, out PropertyValue value)
    {
        var index = Find(name, isSystem: false);
        if (index < 0)
        {
            return message.TryGetUser(name, out value);
        }

        value = _changes[index].Value;

        return !_changes[index].IsRemoval;
    }

    /// <summary>Creates a property or replaces its value.</summary>
    public void Set(string name, bool isSystem, PropertyValue value)
    {
        var index = Find(name, isSystem);
        if (index < 0)
        {
            _changes.Add(new PropertyChange(name, isSystem, IsRemoval: false, value));
        }
        else
        {
            // A property that exists keeps its spelling, but one that was removed is created again.
            var existing = _changes[index];
            _changes[index] = new PropertyChange(existing.IsRemoval ? name : existing.Name, isSystem, IsRemoval: false, value);
        }
    }

    /// <summary>Removes an application property. Does nothing when it is missing.</summary>
    public void Remove(string name)
    {
        var index = Find(name, isSystem: false);
        if (index >= 0)
        {
            _changes.RemoveAt(index);
        }

        if (message.TryGetUser(name, out _))
        {
            _changes.Add(new PropertyChange(name, IsSystem: false, IsRemoval: true, default));
        }
    }

    private int Find(string name, bool isSystem)
    {
        for (var i = 0; i < _changes.Count; i++)
        {
            if (_changes[i].IsSystem == isSystem && string.Equals(_changes[i].Name, name, StringComparison.OrdinalIgnoreCase))
            {
                return i;
            }
        }

        return -1;
    }
}

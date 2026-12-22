using System.Text.Json;

namespace Route127.Azure.Admin;

/// <summary>
/// An object in the file. Finds properties without regard to case, treats null as missing, and reports a value of the wrong type.
/// </summary>
internal sealed class ConfigObject
{
    private readonly Dictionary<string, (string Name, JsonElement Value)> _unread = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConfigProblems _problems;

    /// <summary>Creates an object without properties.</summary>
    public ConfigObject(string path, ConfigProblems problems)
    {
        Path = path;
        _problems = problems;
    }

    /// <summary>Reads the properties of an object.</summary>
    public ConfigObject(JsonElement value, string path, ConfigProblems problems)
        : this(path, problems)
    {
        foreach (var (name, property) in EnumerateProperties(value, path, problems))
        {
            if (_unread.ContainsKey(name))
            {
                WarnAboutRepetition(problems, ConfigText.Append(path, name));
            }

            _unread[name] = (name, property);
        }

        problems.Track(this);
    }

    public string Path { get; }

    /// <summary>The names, as in the file, of the properties that nothing has taken.</summary>
    public IEnumerable<string> UnreadNames => _unread.Values.Select(property => property.Name);

    /// <summary>Returns the properties of an object. A name that is not valid Unicode is an error and left out.</summary>
    public static IEnumerable<(string Name, JsonElement Value)> EnumerateProperties(
        JsonElement value, string path, ConfigProblems problems)
    {
        foreach (var property in value.EnumerateObject())
        {
            string name;
            try
            {
                name = property.Name;
            }
            catch (InvalidOperationException)
            {
                // The name has an escape sequence for half of a surrogate pair.
                problems.AddError(path, "The name of a property has an invalid escape sequence.");
                continue;
            }

            yield return (name, property.Value);
        }
    }

    public static void WarnAboutRepetition(ConfigProblems problems, string path) =>
        problems.AddWarning(path, "This property occurs more than once. The last one is used.");

    /// <summary>Returns a string, or null after adding an error.</summary>
    public static string? ToText(JsonElement value, string path, ConfigProblems problems)
    {
        if (value.ValueKind != JsonValueKind.String)
        {
            AddNotAllowed(problems, path, value, "Use a string.");

            return null;
        }

        try
        {
            return value.GetString();
        }
        catch (InvalidOperationException)
        {
            AddNotAllowed(problems, path, value, "Use a string without invalid escape sequences.");

            return null;
        }
    }

    public static void AddNotAllowed(ConfigProblems problems, string path, JsonElement value, string allowed) =>
        problems.AddError(path, $"{ConfigText.Describe(value)} is not allowed. {allowed}");

    public string PathOf(string name) => ConfigText.Append(Path, name);

    /// <summary>Returns a value and marks it as known. Null when it is missing or null.</summary>
    public JsonElement? Take(string name) =>
        _unread.Remove(name, out var property) && property.Value.ValueKind != JsonValueKind.Null ? property.Value : null;

    /// <summary>Returns a string. Null when it is missing, or after adding an error.</summary>
    public string? TakeText(string name) => Take(name) is { } value ? ToText(value, PathOf(name), _problems) : null;

    public bool? TakeBoolean(string name)
    {
        if (Take(name) is not { } value)
        {
            return null;
        }

        if (value.ValueKind is JsonValueKind.True or JsonValueKind.False)
        {
            return value.GetBoolean();
        }

        AddNotAllowed(_problems, PathOf(name), value, "Use true or false.");

        return null;
    }

    /// <summary>Returns an object, or an empty one when it is missing. Null after adding an error.</summary>
    public ConfigObject? TakeObject(string name)
    {
        var path = PathOf(name);
        if (Take(name) is not { } value)
        {
            return new ConfigObject(path, _problems);
        }

        if (value.ValueKind == JsonValueKind.Object)
        {
            return new ConfigObject(value, path, _problems);
        }

        AddNotAllowed(_problems, path, value, "Use an object.");

        return null;
    }

    /// <summary>Returns the objects of an array. Empty when it is missing. Adds an error for anything else and leaves it out.</summary>
    public List<ConfigObject> TakeObjects(string name)
    {
        List<ConfigObject> items = [];
        if (Take(name) is not { } array)
        {
            return items;
        }

        var path = PathOf(name);
        if (array.ValueKind != JsonValueKind.Array)
        {
            AddNotAllowed(_problems, path, array, "Use an array.");

            return items;
        }

        var index = 0;
        foreach (var value in array.EnumerateArray())
        {
            var itemPath = $"{path}[{index++}]";
            if (value.ValueKind == JsonValueKind.Object)
            {
                items.Add(new ConfigObject(value, itemPath, _problems));
            }
            else
            {
                AddNotAllowed(_problems, itemPath, value, "Use an object.");
            }
        }

        return items;
    }
}

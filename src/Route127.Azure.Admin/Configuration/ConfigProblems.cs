namespace Route127.Azure.Admin;

/// <summary>Collects the errors and warnings about one file.</summary>
internal sealed class ConfigProblems
{
    private readonly List<ConfigFileProblem> _errors = [];
    private readonly List<ConfigFileProblem> _warnings = [];
    private readonly List<ConfigObject> _objects = [];
    private readonly HashSet<string> _errorPaths = new(StringComparer.Ordinal);

    public IReadOnlyList<ConfigFileProblem> Errors => _errors;

    public IReadOnlyList<ConfigFileProblem> Warnings => _warnings;

    /// <summary>Adds an error, unless the path already has one.</summary>
    public void AddError(string path, string message)
    {
        if (_errorPaths.Add(path))
        {
            _errors.Add(new ConfigFileProblem(path, message));
        }
    }

    public void AddWarning(string path, string message) => _warnings.Add(new ConfigFileProblem(path, message));

    /// <summary>Remembers an object, so that <see cref="WarnAboutUnknownProperties"/> checks it.</summary>
    public void Track(ConfigObject item) => _objects.Add(item);

    /// <summary>Adds a warning for each property that nothing has read. Call it once, after the file has been mapped.</summary>
    public void WarnAboutUnknownProperties()
    {
        foreach (var item in _objects)
        {
            foreach (var name in item.UnreadNames)
            {
                AddWarning(ConfigText.Append(item.Path, name), "This property is not known here and is ignored.");
            }
        }
    }
}

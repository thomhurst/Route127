using Route127.Azure.Admin;

namespace Route127.Azure;

/// <summary>
/// A <c>Config.json</c> cannot be used. The message is for people: it names the file and has one line for each error.
/// </summary>
internal sealed class ConfigFileException : Route127ConfigurationException
{
    /// <summary>The file has errors.</summary>
    /// <param name="path">The path of the file, or null when the caller gave its text.</param>
    /// <param name="errors">Every error.</param>
    public ConfigFileException(string? path, IReadOnlyList<ConfigFileProblem> errors)
        : base(string.Join('\n', [path is null ? "Config.json is not valid:" : $"Config.json is not valid: {path}", .. errors.Select(error => $"  {error}")]))
    {
        Errors = errors;
    }

    /// <summary>The file cannot be read.</summary>
    /// <param name="path">The path of the file.</param>
    /// <param name="reason">Why, and what to do. One line.</param>
    /// <param name="innerException">The cause.</param>
    public ConfigFileException(string path, string reason, Exception innerException)
        : base($"Config.json cannot be read: {path}\n  {reason}", innerException)
    {
        Errors = [];
    }

    /// <summary>Every error in the file. Empty when the file cannot be read.</summary>
    public IReadOnlyList<ConfigFileProblem> Errors { get; }
}

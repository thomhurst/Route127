using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;

namespace Route127.Azure.Server.Logging;

/// <summary>The setting for the lowest level that the console log shows.</summary>
internal static class LogLevelSetting
{
    public const string Variable = "ROUTE127_LOG_LEVEL";

    private static readonly LogLevel[] Allowed =
        [LogLevel.Trace, LogLevel.Debug, LogLevel.Information, LogLevel.Warning, LogLevel.Error, LogLevel.None];

    /// <summary>Reads the value of <see cref="Variable"/>. Docker Compose can pass an empty string for an unset variable.</summary>
    public static bool TryParse(string? value, out LogLevel level, [NotNullWhen(false)] out string? error)
    {
        error = null;
        level = LogLevel.Information;

        if (string.IsNullOrEmpty(value))
        {
            return true;
        }

        // Not Enum.TryParse, which also accepts numbers and lists.
        foreach (var allowed in Allowed)
        {
            if (value.Equals(allowed.ToString(), StringComparison.OrdinalIgnoreCase))
            {
                level = allowed;
                return true;
            }
        }

        error = $"{Variable} must be one of {string.Join(", ", Allowed)}, but it is '{value}'.";
        return false;
    }
}

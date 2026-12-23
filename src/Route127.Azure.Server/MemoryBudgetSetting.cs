using System.Diagnostics.CodeAnalysis;
using System.Globalization;

namespace Route127.Azure.Server;

/// <summary>The setting for the memory that messages and other data of clients may use.</summary>
internal static class MemoryBudgetSetting
{
    public const string Variable = "ROUTE127_MEMORY_BUDGET_MB";

    private const long Megabyte = 1024 * 1024;

    /// <summary>Reads the value of <see cref="Variable"/>. Docker Compose can pass an empty string for an unset variable.</summary>
    /// <param name="value">The value.</param>
    /// <param name="availableBytes">The memory that the process can use for its heap.</param>
    /// <param name="budgetInBytes">The budget, or null for the default.</param>
    /// <param name="error">What is wrong with the value.</param>
    public static bool TryParse(string? value, long availableBytes, out long? budgetInBytes, [NotNullWhen(false)] out string? error)
    {
        error = null;
        budgetInBytes = null;
        if (string.IsNullOrEmpty(value))
        {
            return true;
        }

        var available = availableBytes / Megabyte;
        if (long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var megabytes)
            && megabytes >= 1 && megabytes <= available)
        {
            budgetInBytes = megabytes * Megabyte;
            return true;
        }

        error = $"{Variable} must be a whole number from 1 to {available}, the available memory in MB, but it is '{value}'.";
        return false;
    }
}

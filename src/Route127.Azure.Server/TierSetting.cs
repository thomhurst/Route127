using System.Diagnostics.CodeAnalysis;
using Route127.Azure.Broker;

namespace Route127.Azure.Server;

/// <summary>The setting for the tier that the server reports, which decides how large messages can be.</summary>
internal static class TierSetting
{
    public const string Variable = "ROUTE127_TIER";

    private static readonly NamespaceTier[] Allowed = [NamespaceTier.Standard, NamespaceTier.Premium];

    /// <summary>Reads the value of <see cref="Variable"/>. Docker Compose can pass an empty string for an unset variable.</summary>
    public static bool TryParse(string? value, out NamespaceTier tier, [NotNullWhen(false)] out string? error)
    {
        error = null;
        tier = NamespaceTier.Standard;
        if (string.IsNullOrEmpty(value))
        {
            return true;
        }

        // Not Enum.TryParse, which also accepts numbers and lists.
        foreach (var allowed in Allowed)
        {
            if (value.Equals(allowed.ToString(), StringComparison.OrdinalIgnoreCase))
            {
                tier = allowed;
                return true;
            }
        }

        error = $"{Variable} must be one of {string.Join(", ", Allowed)}, but it is '{value}'.";
        return false;
    }
}

using System.Reflection;

namespace Route127.Azure;

/// <summary>The version of this build and the commit it comes from.</summary>
internal static class ServerVersion
{
    public static (string Version, string Commit) Current { get; } =
        Parse(typeof(ServerVersion).Assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion);

    /// <summary>Splits a version such as <c>1.2.3-rc.1+commit</c>. The .NET SDK adds the commit when it knows it.</summary>
    internal static (string Version, string Commit) Parse(string? informationalVersion)
    {
        if (string.IsNullOrEmpty(informationalVersion))
        {
            return ("unknown", "unknown");
        }

        var plus = informationalVersion.IndexOf('+', StringComparison.Ordinal);
        return plus < 0
            ? (informationalVersion, "unknown")
            : (informationalVersion[..plus], informationalVersion[(plus + 1)..]);
    }
}

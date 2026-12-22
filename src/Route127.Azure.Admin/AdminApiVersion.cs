namespace Route127.Azure.Admin;

/// <summary>The versions of the management API. A later version has all elements of an earlier one.</summary>
public enum AdminApiVersion : byte
{
    /// <summary>Version <c>2017-04</c>, which has no <c>MaxMessageSizeInKilobytes</c>.</summary>
    V2017_04,

    /// <summary>Version <c>2021-05</c>. Also stands for a request with a missing or unknown version.</summary>
    V2021_05,

    /// <summary>Version <c>2024-05</c>.</summary>
    V2024_05,
}

internal static class AdminApiVersionExtensions
{
    /// <summary>Returns the version as it appears in a URL.</summary>
    public static string ToText(this AdminApiVersion version) => version switch
    {
        AdminApiVersion.V2017_04 => "2017-04",
        AdminApiVersion.V2024_05 => "2024-05",
        _ => "2021-05",
    };
}

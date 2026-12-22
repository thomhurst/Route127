namespace Route127.Azure.Admin;

internal static class EntityUrl
{
    /// <summary>Returns the name of an entity as part of a URL. A <c>/</c> stays as it is, as in the service.</summary>
    public static string EscapeName(string name) => Uri.EscapeDataString(name).Replace("%2F", "/", StringComparison.Ordinal);
}

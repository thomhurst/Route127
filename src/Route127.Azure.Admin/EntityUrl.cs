namespace Route127.Azure.Admin;

internal static class EntityUrl
{
    /// <summary>
    /// Returns the name of an entity as part of a URL. A <c>/</c> and the <c>$</c> of <c>$Default</c> stay as they are, as in the
    /// service.
    /// </summary>
    public static string EscapeName(string name) =>
        Uri.EscapeDataString(name).Replace("%2F", "/", StringComparison.Ordinal).Replace("%24", "$", StringComparison.Ordinal);
}

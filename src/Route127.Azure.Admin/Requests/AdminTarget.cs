namespace Route127.Azure.Admin;

/// <summary>The parts of a request target.</summary>
internal sealed class AdminTarget
{
    /// <summary>The largest page of the service, and the size of a page when the client does not ask for one.</summary>
    private const int MaxTop = 100;

    /// <summary>Stands in for a target that cannot be read.</summary>
    public static readonly AdminTarget Root = new("", "/");

    private AdminTarget(string path, string display) => (Path, Display) = (path, display);

    /// <summary>The path without its first <c>/</c>, decoded once.</summary>
    public string Path { get; }

    /// <summary>The target as responses repeat it: as it was sent, but with every <c>/</c> of the path in its decoded form.</summary>
    public string Display { get; }

    public AdminApiVersion ApiVersion { get; private set; } = AdminApiVersion.V2021_05;

    /// <summary>How many entities come before the page. Null when the value is not a number.</summary>
    public int? Skip { get; private set; } = 0;

    /// <summary>The size of the page, at most 100. Null when the value is not a number.</summary>
    public int? Top { get; private set; } = MaxTop;

    /// <summary>Reads a target. Returns null when it does not start with <c>/</c>, as in <c>OPTIONS *</c>.</summary>
    public static AdminTarget? Parse(string target)
    {
        if (target is not ['/', ..])
        {
            return null;
        }

        var end = target.IndexOf('?', StringComparison.Ordinal);
        var path = end < 0 ? target : target[..end];
        var query = end < 0 ? "" : target[end..];

        // An invalid escape stays as it is, and becomes a part of the name.
        var result = new AdminTarget(
            Uri.UnescapeDataString(path[1..]), path.Replace("%2F", "/", StringComparison.OrdinalIgnoreCase) + query);
        result.ReadQuery(query.AsSpan().TrimStart('?'));

        return result;
    }

    private void ReadQuery(ReadOnlySpan<char> query)
    {
        foreach (var range in query.Split('&'))
        {
            // Go sends an empty parameter first.
            var parameter = query[range];
            var separator = parameter.IndexOf('=');
            if (separator < 0)
            {
                continue;
            }

            var value = Uri.UnescapeDataString(parameter[(separator + 1)..]);
            switch (Uri.UnescapeDataString(parameter[..separator]).ToLowerInvariant())
            {
                case "api-version":
                    ApiVersion = value switch
                    {
                        "2017-04" => AdminApiVersion.V2017_04,
                        "2024-05" => AdminApiVersion.V2024_05,
                        _ => AdminApiVersion.V2021_05,
                    };
                    break;
                case "$skip":
                    Skip = ReadNumber(value);
                    break;
                case "$top":
                    Top = ReadNumber(value) is { } top ? Math.Min(top, MaxTop) : null;
                    break;
                default:
                    break;
            }
        }
    }

    /// <summary>Reads a number that is not negative. One that is too large becomes the largest, which is behind every list.</summary>
    private static int? ReadNumber(string text) =>
        text.Length == 0 || text.AsSpan().ContainsAnyExceptInRange('0', '9') ? null
        : int.TryParse(text, System.Globalization.CultureInfo.InvariantCulture, out var value) ? value
        : int.MaxValue;
}

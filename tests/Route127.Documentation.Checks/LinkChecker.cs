using System.Text.RegularExpressions;

namespace Route127.Documentation.Checks;

/// <summary>Finds the links between the files of the repository that lead nowhere. Links to other sites are not checked.</summary>
/// <param name="files">The files, relative to the root of the repository, with forward slashes.</param>
/// <param name="read">Reads one of those files.</param>
internal sealed partial class LinkChecker(IReadOnlyCollection<string> files, Func<string, string> read)
{
    // Exact names, because GitHub compares the case and the file system of a developer may not.
    private readonly HashSet<string> _files = new(files, StringComparer.Ordinal);
    private readonly HashSet<string> _directories = new(files.SelectMany(GetDirectories), StringComparer.Ordinal);
    private readonly Dictionary<string, MarkdownPage> _pages = new(StringComparer.Ordinal);

    /// <summary>Returns one line for each broken link, with the file, the line, the link and the reason.</summary>
    public IReadOnlyList<string> FindBrokenLinks() =>
    [
        .. from file in files
           where IsMarkdown(file)
           from link in GetPage(file).Links
           let problem = FindProblem(file, link.Url)
           where problem is not null
           select $"{file}:{link.Line}: {link.Url} ({problem})",
    ];

    private string? FindProblem(string file, string url)
    {
        var target = url;
        var directory = GetParent(file);
        if (RepositoryUrl().Match(url) is { Success: true } match)
        {
            target = url[match.Length..];
            directory = "";
        }
        else if (OtherSite().IsMatch(url))
        {
            return null;
        }

        var parts = target.Split('#', 2);
        var path = Uri.UnescapeDataString(parts[0].Split('?', 2)[0]);
        var anchor = parts.Length == 2 ? Uri.UnescapeDataString(parts[1]) : "";

        // A link that is only an anchor belongs to its own page. A path that starts with a slash starts at the root.
        var resolved = path.Length == 0 && target == url ? file : Resolve(path.StartsWith('/') ? "" : directory, path);
        if (resolved is null)
        {
            return "it leaves the repository";
        }

        if (_directories.Contains(resolved))
        {
            // GitHub shows the README below the files of a directory.
            resolved = resolved.Length == 0 ? "README.md" : $"{resolved}/README.md";
            if (anchor.Length == 0)
            {
                return null;
            }
        }

        if (!_files.Contains(resolved))
        {
            return $"{resolved} does not exist, or is not added to Git";
        }

        return anchor.Length == 0 || !IsMarkdown(resolved) || GetPage(resolved).Anchors.Contains(anchor)
            ? null
            : $"{resolved} has no heading with this anchor";
    }

    private MarkdownPage GetPage(string file)
    {
        if (!_pages.TryGetValue(file, out var page))
        {
            page = MarkdownPage.Parse(read(file));
            _pages.Add(file, page);
        }

        return page;
    }

    /// <summary>Returns the path from the root of the repository, or <see langword="null"/> when it is outside.</summary>
    private static string? Resolve(string directory, string path)
    {
        var segments = new List<string>(directory.Split('/', StringSplitOptions.RemoveEmptyEntries));
        foreach (var segment in path.Split('/', StringSplitOptions.RemoveEmptyEntries))
        {
            if (segment != "..")
            {
                if (segment != ".")
                {
                    segments.Add(segment);
                }
            }
            else if (segments.Count == 0)
            {
                return null;
            }
            else
            {
                segments.RemoveAt(segments.Count - 1);
            }
        }

        return string.Join('/', segments);
    }

    private static IEnumerable<string> GetDirectories(string file)
    {
        while (file.Length > 0)
        {
            file = GetParent(file);
            yield return file;
        }
    }

    private static string GetParent(string path) => path[..Math.Max(path.LastIndexOf('/'), 0)];

    private static bool IsMarkdown(string file) =>
        file.EndsWith(".md", StringComparison.OrdinalIgnoreCase) || file.EndsWith(".mdx", StringComparison.OrdinalIgnoreCase);

    [GeneratedRegex("^https://github\\.com/thomhurst/Route127/(?:blob|tree)/main(?=[/?#]|$)", RegexOptions.IgnoreCase)]
    private static partial Regex RepositoryUrl();

    [GeneratedRegex("^(?:[a-z][a-z0-9+.-]*:|//)", RegexOptions.IgnoreCase)]
    private static partial Regex OtherSite();
}

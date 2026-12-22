using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin.Tests;

/// <summary>A recorded body from the Recordings directory, whose README.md names the sources.</summary>
internal static class Recording
{
    public const string Host = "example.servicebus.windows.net";

    public static byte[] ReadBytes(string name)
    {
        using var stream = typeof(Recording).Assembly.GetManifestResourceStream(name)
            ?? throw new ArgumentException($"There is no recording '{name}'.");
        using var bytes = new MemoryStream();
        stream.CopyTo(bytes);

        return bytes.ToArray();
    }

    /// <summary>Returns a recorded response in the form that <see cref="Normalize"/> gives.</summary>
    public static string ReadResponse(string name) => Normalize(Encoding.UTF8.GetString(ReadBytes(name)).TrimEnd('\n'));

    /// <summary>
    /// Gives an element without content one spelling. The service uses <c>&lt;link/&gt;</c> and <c>&lt;link&gt;&lt;/link&gt;</c>,
    /// and <see cref="System.Xml.XmlWriter"/> <c>&lt;link /&gt;</c>. For other elements, only the space is removed. Nothing else is
    /// changed.
    /// </summary>
    public static string Normalize(string xml) =>
        Regex.Replace(Regex.Replace(xml, "(<link [^<>]*?)(?: ?/>|></link>)", "$1/>"), "(<[^<>]*?) />", "$1/>");

    /// <summary>Removes elements of a description.</summary>
    public static string Without(string xml, params string[] elements) =>
        elements.Aggregate(xml, (text, name) => Regex.Replace(text, $"<{name}[ >].*?</{name}>", ""));

    /// <summary>Returns the times of a recorded entry. The counts of all recordings are zero.</summary>
    public static EntityRuntimeInfo ReadRuntime(string name)
    {
        var xml = ReadResponse(name);

        return new EntityRuntimeInfo(0, 0, 0, 0, 0, 0, 0, Time("CreatedAt"), Time("UpdatedAt"), default);

        DateTimeOffset Time(string element) => ReadTime(xml, element);
    }

    /// <summary>Returns the time in the first element with the name.</summary>
    public static DateTimeOffset ReadTime(string xml, string element) =>
        DateTimeOffset.Parse(Regex.Match(xml, $"<{element}>(.*?)</{element}>").Groups[1].Value, CultureInfo.InvariantCulture);

    public static AdminRequest Request(string target, AdminApiVersion version = AdminApiVersion.V2021_05) => new()
    {
        Scheme = "https",
        Host = Host,
        Target = target,
        NamespaceName = "example",
        ApiVersion = version,
    };
}

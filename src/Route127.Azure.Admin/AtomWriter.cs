using System.Buffers;
using System.Globalization;
using System.Text;
using System.Xml;

namespace Route127.Azure.Admin;

/// <summary>Writes the parts that all responses share, and values in the form that the service uses.</summary>
/// <remarks>
/// All text goes through this class, which replaces the characters that XML 1.0 does not allow. Names and error texts come from
/// clients and can contain them, and writing must not fail because of that.
/// </remarks>
internal readonly struct AtomWriter : IDisposable
{
    private const string AtomDateFormat = "yyyy-MM-dd'T'HH:mm:ss'Z'";

    private readonly XmlWriter _xml;

    public AtomWriter(IBufferWriter<byte> output) =>
        _xml = XmlWriter.Create(new BufferWriterStream(output), new XmlWriterSettings
        {
            Encoding = new UTF8Encoding(encoderShouldEmitUTF8Identifier: false),
            OmitXmlDeclaration = true,

            // The default would turn a carriage return into a line feed, and the service writes it as a character reference.
            NewLineHandling = NewLineHandling.Entitize,
        });

    /// <summary>Completes the output.</summary>
    public void Dispose() => _xml.Dispose();

    /// <summary>Starts an entry, up to and including the start of its content. End it with <see cref="EndEntry"/>.</summary>
    /// <param name="id">The absolute URL of the entry.</param>
    /// <param name="self">The link to the entry.</param>
    /// <param name="title">The name.</param>
    /// <param name="author">The name of the namespace, or null to leave it out.</param>
    /// <param name="published">When the entity was created, or null to leave it out.</param>
    /// <param name="updated">When the entity last changed.</param>
    /// <param name="feedUrl">The URL of the feed that the entry is in, or null.</param>
    public void StartEntry(
        string id, string self, string title, string? author, DateTimeOffset? published, DateTimeOffset updated,
        string? feedUrl = null)
    {
        _xml.WriteStartElement("entry", XmlNamespaces.Atom);
        if (feedUrl is not null)
        {
            _xml.WriteAttributeString("xml", "base", null, Clean(feedUrl));
        }

        WriteAtom("id", id);
        WriteAtomText("title", title);
        if (published is { } created)
        {
            WriteAtom("published", FormatAtomDate(created));
        }

        WriteAtom("updated", FormatAtomDate(updated));
        if (author is not null)
        {
            _xml.WriteStartElement("author", XmlNamespaces.Atom);
            WriteAtom("name", author);
            _xml.WriteEndElement();
        }

        WriteLink("self", self);
        _xml.WriteStartElement("content", XmlNamespaces.Atom);
        _xml.WriteAttributeString("type", "application/xml");
    }

    public void EndEntry()
    {
        _xml.WriteEndElement();
        _xml.WriteEndElement();
    }

    /// <summary>Starts a feed. End it with <see cref="End"/>.</summary>
    /// <param name="title">What the feed lists.</param>
    /// <param name="url">The URL of the request.</param>
    /// <param name="next">The URL of the next page, or null when there is none.</param>
    /// <param name="updated">The time of the response.</param>
    public void StartFeed(string title, string url, string? next, DateTimeOffset updated)
    {
        _xml.WriteStartElement("feed", XmlNamespaces.Atom);
        WriteAtomText("title", title);
        WriteAtom("id", url);
        WriteAtom("updated", FormatAtomDate(updated));

        // Python takes the second of exactly two links as the next page, so there are no others and the order matters.
        WriteLink("self", url);
        if (next is not null)
        {
            WriteLink("next", next);
        }
    }

    /// <summary>Writes the feed that the service returns instead of an entity that does not exist.</summary>
    public void WriteMissingEntityFeed(Guid id, DateTimeOffset now)
    {
        _xml.WriteStartElement("feed", XmlNamespaces.Atom);
        WriteAtomText("title", "Publicly Listed Services");
        WriteAtomText("subtitle", "This is the list of publicly-listed services currently available.");
        WriteAtom("id", $"uuid:{id:D};id=1");
        WriteAtom("updated", FormatAtomDate(now));
        WriteAtom("generator", "Service Bus 1.1");
        _xml.WriteEndElement();
    }

    /// <summary>Writes the body of an error.</summary>
    public void WriteError(int statusCode, string detail)
    {
        _xml.WriteStartElement("Error");
        _xml.WriteElementString("Code", statusCode.ToString(CultureInfo.InvariantCulture));
        _xml.WriteElementString("Detail", Clean(detail));
        _xml.WriteEndElement();
    }

    /// <summary>Starts the element that holds a description. End it with <see cref="End"/>.</summary>
    public void StartDescription(string name)
    {
        _xml.WriteStartElement(name, XmlNamespaces.Description);

        // Without the first line, the writer would declare the default namespace last, and the service has it first.
        _xml.WriteAttributeString("xmlns", XmlNamespaces.Description);
        _xml.WriteAttributeString("xmlns", "i", null, XmlNamespaces.SchemaInstance);
    }

    /// <summary>Starts an element of a description. End it with <see cref="End"/>.</summary>
    public void Start(string name) => _xml.WriteStartElement(name, XmlNamespaces.Description);

    /// <summary>Starts an element of a description that has an <c>i:type</c>. End it with <see cref="End"/>.</summary>
    public void Start(string name, string type)
    {
        Start(name);
        _xml.WriteAttributeString("i", "type", XmlNamespaces.SchemaInstance, type);
    }

    /// <summary>Starts an element whose children are in the namespace for counts. End it with <see cref="End"/>.</summary>
    public void StartCounts(string name, string prefix)
    {
        Start(name);
        _xml.WriteAttributeString("xmlns", prefix, null, XmlNamespaces.CountDetails);
    }

    public void WriteCount(string prefix, string name, long value) =>
        _xml.WriteElementString(prefix, name, XmlNamespaces.CountDetails, XmlConvert.ToString(value));

    /// <summary>Writes an element whose <c>i:type</c> is in another namespace, which the element declares.</summary>
    public void WriteTyped(string name, string prefix, string typeNamespace, string type, string value)
    {
        Start(name, $"{prefix}:{type}");
        _xml.WriteAttributeString("xmlns", prefix, null, typeNamespace);
        _xml.WriteString(Clean(value));
        _xml.WriteEndElement();
    }

    /// <summary>Ends the element that was started last. An empty element gets an end tag, as in the service.</summary>
    public void End() => _xml.WriteFullEndElement();

    /// <summary>Ends the element that was started last. An empty element gets no end tag, as in the rules of the service.</summary>
    public void EndShort() => _xml.WriteEndElement();

    public void Write(string name, string value) => _xml.WriteElementString(name, XmlNamespaces.Description, Clean(value));

    public void Write(string name, bool value) => Write(name, XmlConvert.ToString(value));

    public void Write(string name, long value) => Write(name, XmlConvert.ToString(value));

    public void Write(string name, TimeSpan value) => Write(name, XmlConvert.ToString(value));

    /// <summary>Writes a time in UTC with up to three decimal places.</summary>
    public void Write(string name, DateTimeOffset value) =>
        Write(name, value.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.FFF'Z'", CultureInfo.InvariantCulture));

    /// <summary>Writes a time in UTC with all its decimal places, as the service does for subscriptions and rules.</summary>
    public void WriteExact(string name, DateTimeOffset value) => Write(name, FormatExact(value));

    /// <summary>Returns a time in UTC with up to seven decimal places.</summary>
    public static string FormatExact(DateTimeOffset value) =>
        value.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.FFFFFFF'Z'", CultureInfo.InvariantCulture);

    private static string FormatAtomDate(DateTimeOffset value) =>
        value.UtcDateTime.ToString(AtomDateFormat, CultureInfo.InvariantCulture);

    /// <summary>Replaces every character that XML 1.0 does not allow, and every half of a surrogate pair, with U+FFFD.</summary>
    private static string Clean(string text)
    {
        var index = FindInvalid(text, 0);
        if (index < 0)
        {
            return text;
        }

        var characters = text.ToCharArray();
        for (; index >= 0; index = FindInvalid(text, index + 1))
        {
            characters[index] = '\uFFFD';
        }

        return new string(characters);
    }

    private static int FindInvalid(string text, int start)
    {
        for (var i = start; i < text.Length; i++)
        {
            if (XmlConvert.IsXmlChar(text[i]))
            {
                continue;
            }

            if (i + 1 < text.Length && XmlConvert.IsXmlSurrogatePair(text[i + 1], text[i]))
            {
                i++;
                continue;
            }

            return i;
        }

        return -1;
    }

    private void WriteAtom(string name, string value) => _xml.WriteElementString(name, XmlNamespaces.Atom, Clean(value));

    private void WriteAtomText(string name, string value)
    {
        _xml.WriteStartElement(name, XmlNamespaces.Atom);
        _xml.WriteAttributeString("type", "text");
        _xml.WriteString(Clean(value));
        _xml.WriteEndElement();
    }

    private void WriteLink(string relation, string url)
    {
        _xml.WriteStartElement("link", XmlNamespaces.Atom);
        _xml.WriteAttributeString("rel", relation);
        _xml.WriteAttributeString("href", Clean(url));
        _xml.WriteEndElement();
    }
}

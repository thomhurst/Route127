using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Xml;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>The value of an <c>i:type</c> attribute.</summary>
/// <param name="Namespace">The namespace of the prefix, or null when the prefix is not declared.</param>
/// <param name="Name">The name without the prefix.</param>
/// <param name="Text">The value as the client sent it.</param>
internal readonly record struct TypeName(string? Namespace, string Name, string Text);

/// <summary>Reads the description in the body of a request.</summary>
/// <remarks>
/// Elements are matched by local name and namespace, never by prefix. The first problem is kept in <see cref="Error"/>, and
/// reading stops there. Only <see cref="XmlException"/> can come out of a member, and <see cref="Read{T}"/> catches it.
/// </remarks>
internal sealed class DescriptionReader
{
    private static readonly XmlReaderSettings Settings = new()
    {
        DtdProcessing = DtdProcessing.Prohibit,
        XmlResolver = null,
        IgnoreComments = true,
        IgnoreProcessingInstructions = true,
    };

    private readonly XmlReader _xml;

    private DescriptionReader(XmlReader xml) => _xml = xml;

    /// <summary>The first problem, or success.</summary>
    public BrokerError Error { get; private set; }

    /// <summary>The local name of the current element.</summary>
    public string Name => _xml.LocalName;

    /// <summary>Reads the description in the content of an Atom entry.</summary>
    /// <param name="body">The body of the request.</param>
    /// <param name="expected">The names of the descriptions that are allowed, for the error text.</param>
    /// <param name="read">
    /// Reads the current element and moves behind it. Returns null, without moving, when the element has another name.
    /// </param>
    public static BrokerResult<T> Read<T>(ReadOnlyMemory<byte> body, string expected, Func<DescriptionReader, T?> read)
        where T : class
    {
        using var stream = OpenStream(body);
        using var xml = XmlReader.Create(stream, Settings);
        var reader = new DescriptionReader(xml);
        try
        {
            var description = reader.ReadEntry(read);
            if (!reader.Error.IsSuccess)
            {
                return new BrokerResult<T>(reader.Error, null);
            }

            // Anything that is wrong behind the description makes the body invalid too.
            while (xml.Read())
            {
            }

            return description is null
                ? new BrokerResult<T>(BadRequest($"The body must be an Atom entry with a {expected} in its content."), null)
                : new BrokerResult<T>(default, description);
        }
        catch (XmlException exception)
        {
            return new BrokerResult<T>(
                BadRequest(string.Create(
                    CultureInfo.InvariantCulture,
                    $"The body is not valid XML, or has a document type declaration, which is not allowed. Line {exception.LineNumber}, position {exception.LinePosition}.")),
                null);
        }
    }

    /// <summary>
    /// Moves to the next child in the namespace of descriptions. Children in other namespaces are skipped. Returns false behind
    /// the end of the parent, or after an error. Call <see cref="Enter"/> first.
    /// </summary>
    public bool NextChild() => NextChild(XmlNamespaces.Description);

    /// <summary>Moves into the current element. Returns false, behind the element, when it is empty.</summary>
    public bool Enter()
    {
        var isEmpty = _xml.IsEmptyElement;
        _xml.Read();

        return !isEmpty;
    }

    public void Skip() => _xml.Skip();

    /// <summary>Keeps an error, unless there is one already.</summary>
    public void Fail(BrokerErrorCode code, string detail)
    {
        if (Error.IsSuccess)
        {
            Error = new BrokerError(code, detail);
        }
    }

    /// <summary>Keeps the error for a request that cannot be read, unless there is an error already.</summary>
    public void FailRequest(string reason) => Fail(BrokerErrorCode.InvalidArgument, BadRequest(reason).Detail!);

    /// <summary>Returns the <c>i:type</c> of the current element, or null when it has none.</summary>
    public TypeName? GetTypeName()
    {
        if (_xml.GetAttribute("type", XmlNamespaces.SchemaInstance)?.Trim() is not { } text)
        {
            return null;
        }

        var colon = text.IndexOf(':', StringComparison.Ordinal);

        return new TypeName(_xml.LookupNamespace(colon < 0 ? "" : text[..colon]), text[(colon + 1)..], text);
    }

    /// <summary>Moves behind the current element and returns true, if it says that it has no value.</summary>
    public bool SkipNil()
    {
        if (_xml.GetAttribute("nil", XmlNamespaces.SchemaInstance) is not ("true" or "1"))
        {
            return false;
        }

        _xml.Skip();

        return true;
    }

    /// <summary>Reads the current element. Returns null when it says that it has no value.</summary>
    public string? ReadString() => SkipNil() ? null : ReadText();

    public bool? ReadBoolean()
    {
        var name = Name;

        return ReadString()?.Trim() switch
        {
            null => null,
            "true" or "1" => true,
            "false" or "0" => false,
            _ => FailValue<bool>(name, "true or false"),
        };
    }

    public int? ReadInt32()
    {
        var name = Name;
        var text = ReadString();

        return text is null ? null
            : int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) ? value
            : FailValue<int>(name, "a 32-bit integer");
    }

    public long? ReadInt64()
    {
        var name = Name;
        var text = ReadString();

        return text is null ? null
            : long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var value) ? value
            : FailValue<long>(name, "a 64-bit integer");
    }

    public TimeSpan? ReadDuration()
    {
        var name = Name;
        var text = ReadString()?.Trim();
        if (text is null)
        {
            return null;
        }

        try
        {
            var value = XmlConvert.ToTimeSpan(text);

            // Java and Python send the unlimited duration with fewer digits, and the service returns the exact one.
            return value > TimeSpan.FromDays(TimeSpan.MaxValue.Days) ? TimeSpan.MaxValue : value;
        }
        // A number that does not fit 32 bits is a FormatException, and so refused. No SDK sends one.
        catch (OverflowException) when (text is not ['-', ..])
        {
            return TimeSpan.MaxValue;
        }
        catch (Exception exception) when (exception is FormatException or OverflowException)
        {
            return FailValue<TimeSpan>(name, "an ISO 8601 duration");
        }
    }

    private static MemoryStream OpenStream(ReadOnlyMemory<byte> body) =>
        MemoryMarshal.TryGetArray(body, out var segment)
            ? new MemoryStream(segment.Array!, segment.Offset, segment.Count, writable: false)
            : new MemoryStream(body.ToArray(), writable: false);

    private static BrokerError BadRequest(string reason) => new(BrokerErrorCode.InvalidArgument, "Bad Request. " + reason);

    private T? ReadEntry<T>(Func<DescriptionReader, T?> read)
        where T : class
    {
        if (_xml.MoveToContent() != XmlNodeType.Element || Name != "entry" || _xml.NamespaceURI != XmlNamespaces.Atom)
        {
            return null;
        }

        T? description = null;
        for (var inEntry = Enter(); inEntry && NextChild(XmlNamespaces.Atom);)
        {
            if (Name != "content" || description is not null)
            {
                Skip();
                continue;
            }

            for (var inContent = Enter(); inContent && NextChild();)
            {
                var found = description is null ? read(this) : null;
                if (found is null && Error.IsSuccess)
                {
                    Skip();
                }

                description ??= found;
            }
        }

        return description;
    }

    /// <summary>Reads the text of the current element. Fails when it has child elements.</summary>
    private string? ReadText()
    {
        var name = Name;
        var text = new StringBuilder();
        for (var inside = Enter(); inside; _xml.Read())
        {
            switch (_xml.NodeType)
            {
                case XmlNodeType.Element:
                    Error = BadRequest($"The value of {name} must be text.");

                    return null;
                case XmlNodeType.EndElement:
                    inside = false;
                    break;
                default:
                    text.Append(_xml.Value);
                    break;
            }
        }

        return text.ToString();
    }

    private bool NextChild(string namespaceUri)
    {
        while (Error.IsSuccess)
        {
            switch (_xml.MoveToContent())
            {
                case XmlNodeType.Element when _xml.NamespaceURI == namespaceUri:
                    return true;
                case XmlNodeType.Element:
                    _xml.Skip();
                    break;
                case XmlNodeType.EndElement:
                    _xml.Read();
                    return false;
                default:
                    _xml.Read();
                    break;
            }
        }

        return false;
    }

    private T? FailValue<T>(string name, string expected)
        where T : struct
    {
        // The value is not repeated, because it can be very long.
        Error = BadRequest($"The value of {name} must be {expected}.");

        return null;
    }
}

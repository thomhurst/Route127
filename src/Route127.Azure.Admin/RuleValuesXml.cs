using System.Xml;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>Reads and writes the parameters of an expression and the properties of a correlation filter.</summary>
internal static class RuleValuesXml
{
    private const string Item = "KeyValueOfstringanyType";

    /// <summary>Reads the current element. Returns null when it says that it has no value.</summary>
    public static IReadOnlyDictionary<string, PropertyValue>? Read(DescriptionReader reader)
    {
        if (reader.SkipNil())
        {
            return null;
        }

        // Clients can have names that differ only in case, so these are separate values.
        var values = new Dictionary<string, PropertyValue>(StringComparer.Ordinal);
        for (var inside = reader.Enter(); inside && reader.NextChild();)
        {
            if (reader.Name == Item)
            {
                ReadItem(reader, values);
            }
            else
            {
                reader.FailRequest($"The element {Quote(reader.Name)} is not supported in a list of values.");
            }
        }

        return values;
    }

    /// <summary>Writes the element with the values.</summary>
    public static void Write(
        AtomWriter writer, string name, IReadOnlyDictionary<string, PropertyValue>? values, bool isInFeed)
    {
        // JavaScript cuts off five characters to get the type, so the prefix must have four.
        var prefix = isInFeed ? "d5p1" : "d6p1";
        writer.Start(name);
        foreach (var (key, value) in values ?? new Dictionary<string, PropertyValue>())
        {
            var (type, text) = Format(value);
            writer.Start(Item);
            writer.Write("Key", key);
            writer.WriteTyped(
                "Value", prefix, value.Kind == PropertyValueKind.TimeSpan ? XmlNamespaces.Serialization : XmlNamespaces.Schema,
                type, text);
            writer.End();
        }

        writer.EndShort();
    }

    /// <summary>Returns text from a client for an error, cut to a length that is easy to read.</summary>
    public static string Quote(string text) => text.Length <= 100 ? $"'{text}'" : $"'{text.AsSpan(0, 100)}...'";

    private static void ReadItem(DescriptionReader reader, Dictionary<string, PropertyValue> values)
    {
        string? key = null, text = null;
        TypeName? type = null;
        for (var inside = reader.Enter(); inside && reader.NextChild();)
        {
            switch (reader.Name)
            {
                case "Key" when key is null:
                    key = reader.ReadString();
                    break;
                case "Value" when text is null:
                    type = reader.GetTypeName();
                    text = reader.ReadString();
                    break;
                default:
                    reader.FailRequest($"The element {Quote(reader.Name)} is not supported in a {Item}, or occurs more than once.");
                    break;
            }
        }

        // From here on, an error of the loop above stays, because the reader keeps the first one.
        if (key is null)
        {
            reader.FailRequest($"A {Item} has no Key.");
        }
        else if (text is null || type is not { } typeName)
        {
            reader.FailRequest($"The value of {Quote(key)} is missing or has no type.");
        }
        else if (GetKind(typeName) is not { } kind)
        {
            reader.FailRequest($"The type {Quote(typeName.Text)} of the value of {Quote(key)} is not supported.");
        }
        else if (Parse(kind, text) is not { } value)
        {
            reader.FailRequest($"The value of {Quote(key)} is not a valid {typeName.Name}.");
        }
        else if (!values.TryAdd(key, value))
        {
            reader.FailRequest($"The name {Quote(key)} occurs more than once.");
        }
    }

    private static PropertyValueKind? GetKind(TypeName type) => (type.Namespace, type.Name) switch
    {
        (XmlNamespaces.Schema, "string") => PropertyValueKind.String,
        (XmlNamespaces.Schema, "int") => PropertyValueKind.Int32,
        (XmlNamespaces.Schema, "long") => PropertyValueKind.Int64,
        (XmlNamespaces.Schema, "boolean") => PropertyValueKind.Boolean,
        (XmlNamespaces.Schema, "double") => PropertyValueKind.Double,
        (XmlNamespaces.Schema, "dateTime") => PropertyValueKind.DateTime,

        // The SDKs send the first namespace, and the service answers with the second.
        (XmlNamespaces.Schema or XmlNamespaces.Serialization, "duration") => PropertyValueKind.TimeSpan,
        _ => null,
    };

    private static PropertyValue? Parse(PropertyValueKind kind, string text)
    {
        try
        {
            return kind switch
            {
                PropertyValueKind.Int32 => PropertyValue.FromInt32(XmlConvert.ToInt32(text)),
                PropertyValueKind.Int64 => PropertyValue.FromInt64(XmlConvert.ToInt64(text)),
                PropertyValueKind.Boolean => PropertyValue.FromBoolean(XmlConvert.ToBoolean(text)),
                PropertyValueKind.Double => PropertyValue.FromDouble(XmlConvert.ToDouble(text)),
                PropertyValueKind.DateTime => ParseDateTime(text.Trim()),
                PropertyValueKind.TimeSpan => PropertyValue.FromTimeSpan(XmlConvert.ToTimeSpan(text)),
                _ => PropertyValue.FromString(text),
            };
        }
        catch (Exception exception) when (exception is FormatException or OverflowException or ArgumentOutOfRangeException)
        {
            return null;
        }
    }

    private static PropertyValue? ParseDateTime(string text)
    {
        // The method below also reads other types, such as a time without a date, for which it would use the current date.
        if (text.IndexOf('T', StringComparison.Ordinal) < "yyyy-MM-dd".Length)
        {
            return null;
        }

        // Python sends no time zone and means UTC.
        return PropertyValue.FromDateTime(XmlConvert.ToDateTime(text, XmlDateTimeSerializationMode.Utc));
    }

    private static (string Type, string Text) Format(PropertyValue value) => value.Kind switch
    {
        PropertyValueKind.Int32 => ("int", XmlConvert.ToString(value.Bits)),
        PropertyValueKind.Int64 => ("long", XmlConvert.ToString(value.Bits)),
        PropertyValueKind.Boolean => ("boolean", XmlConvert.ToString(value.Bits != 0)),
        PropertyValueKind.Double => ("double", XmlConvert.ToString(BitConverter.Int64BitsToDouble(value.Bits))),
        PropertyValueKind.DateTime => ("dateTime", AtomWriter.FormatExact(new DateTimeOffset(value.Bits, TimeSpan.Zero))),
        PropertyValueKind.TimeSpan => ("duration", XmlConvert.ToString(new TimeSpan(value.Bits))),

        // The other types can only come from a rule that was added over AMQP or in code. The SDKs know no type for them. An unknown
        // one makes JavaScript and Go fail for the whole list, and a value without a type does so for .NET. All of them read text.
        PropertyValueKind.Binary or PropertyValueKind.Encoded => ("string", Convert.ToBase64String((byte[])value.Reference!)),
        _ => ("string", (string?)value.Reference ?? ""),
    };
}

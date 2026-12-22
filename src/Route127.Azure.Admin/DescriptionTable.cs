using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>What the elements of one entry are written from.</summary>
internal readonly record struct EntrySource<T>(
    T Description, EntityRuntimeInfo Runtime, string Host, EntryForm Form, bool IsInFeed = false);

/// <summary>One element of a description.</summary>
/// <param name="Name">The name of the element.</param>
/// <param name="Write">Writes the element, or nothing when it has no value.</param>
internal sealed record DescriptionElement<T>(string Name, Action<AtomWriter, string, EntrySource<T>> Write)
{
    /// <summary>
    /// Reads the current element and returns the description with its value. Null for an element that only the service sets,
    /// which clients may send back.
    /// </summary>
    public Func<T, DescriptionReader, T>? Read { get; init; }

    /// <summary>The forms of an entry that have the element.</summary>
    public EntryForm Forms { get; init; } = EntryForm.Get | EntryForm.Create | EntryForm.Update;

    /// <summary>The first version that has the element.</summary>
    public AdminApiVersion Since { get; init; }
}

/// <summary>The elements of one type of description, in the order in which the service writes them.</summary>
/// <param name="name">The name of the element that holds the description.</param>
/// <param name="elements">The elements.</param>
internal sealed class DescriptionTable<T>(string name, DescriptionElement<T>[] elements)
    where T : class
{
    public string Name => name;

    public void Write(AtomWriter writer, in EntrySource<T> source, AdminApiVersion version)
    {
        writer.StartDescription(name);
        foreach (var element in elements)
        {
            if (element.Forms.HasFlag(source.Form) && version >= element.Since)
            {
                element.Write(writer, element.Name, source);
            }
        }

        writer.End();
    }

    /// <summary>Reads the current element, which has the name of this table. Elements can be in any order.</summary>
    /// <param name="reader">The reader. It has the error, if there is one.</param>
    /// <param name="description">A description without values.</param>
    /// <param name="version">The version of the request.</param>
    /// <param name="readOther">
    /// Reads an element that is in the request but not in the description. Returns false, without moving, for any other element.
    /// </param>
    public T Read(
        DescriptionReader reader, T description, AdminApiVersion version, Func<DescriptionReader, bool>? readOther = null)
    {
        for (var inside = reader.Enter(); inside && reader.NextChild();)
        {
            var element = Find(reader.Name);
            if (element?.Read is not { } read)
            {
                if (readOther?.Invoke(reader) is not true)
                {
                    reader.Skip();
                }
            }
            else if (version < element.Since)
            {
                reader.Fail(
                    BrokerErrorCode.NotSupported,
                    $"The entity description of type '{name}' has unsupported properties for api-version '{version.ToText()}' in the request. Try including the correct api-version query string in the request. ");
            }
            else
            {
                description = read(description, reader);
            }
        }

        return description;
    }

    private DescriptionElement<T>? Find(string elementName)
    {
        foreach (var element in elements)
        {
            if (element.Name == elementName)
            {
                return element;
            }
        }

        return null;
    }
}

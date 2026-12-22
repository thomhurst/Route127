using System.Buffers;
using System.Globalization;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>One page of a list.</summary>
/// <param name="Skip">How many entities come before the page.</param>
/// <param name="Top">The largest number of entities on the page, after the limit of the service was applied.</param>
/// <param name="Now">The time of the response.</param>
public readonly record struct FeedPage(int Skip, int Top, DateTimeOffset Now)
{
    /// <summary>Returns the URL of the next page, or null when this page is not full.</summary>
    /// <param name="request">The request.</param>
    /// <param name="path">The path of the list, without a leading <c>/</c>.</param>
    /// <param name="count">The number of entries on this page.</param>
    internal string? GetNextUrl(AdminRequest request, string path, int count) =>
        // An empty page is never full. Otherwise a client that asks for pages of 0 would follow the link forever.
        count > 0 && count >= Top
            ? string.Create(
                CultureInfo.InvariantCulture,
                $"{request.Scheme}://{request.Host}/{path}?api-version={request.ApiVersion.ToText()}&enrich=False&%24skip={(long)Skip + Top}&%24top={Top}")
            : null;
}

/// <summary>Reads and writes the Atom XML of queues and topics.</summary>
/// <remarks>
/// Pure functions, so any thread can call them. A description that is written must have every value set, as results of
/// <see cref="INamespaceManager"/> have. Anything else is a defect of the caller and throws <see cref="ArgumentException"/>.
/// </remarks>
public static class EntityXml
{
    /// <summary>Reads the body of a request that creates or changes a queue or topic. The body says which of the two it is.</summary>
    /// <param name="body">The body. The caller limits its size.</param>
    /// <param name="name">The name in the path of the request.</param>
    /// <param name="version">The version that the client asked for.</param>
    /// <returns>
    /// A <see cref="QueueDescription"/> or <see cref="TopicDescription"/> in which null means "not supplied", or an error. The
    /// detail of an error is the text that follows the sub-code <c>40000</c> in the response. The values are not validated.
    /// </returns>
    public static BrokerResult<EntityDescription> ReadEntry(ReadOnlyMemory<byte> body, string name, AdminApiVersion version) =>
        DescriptionReader.Read<EntityDescription>(
            body, $"{QueueXml.Table.Name} or {TopicXml.Table.Name}", reader =>
                reader.Name == QueueXml.Table.Name ? QueueXml.Table.Read(reader, new QueueDescription(name), version)
                : reader.Name == TopicXml.Table.Name ? TopicXml.Table.Read(reader, new TopicDescription(name), version)
                : null);

    /// <summary>Writes the entry of a queue.</summary>
    public static void WriteEntry(
        IBufferWriter<byte> output, AdminRequest request, QueueDescription queue, in EntityRuntimeInfo runtime, EntryForm form) =>
        WriteEntry(output, request, QueueXml.Table, queue, runtime, form);

    /// <summary>Writes the entry of a topic.</summary>
    public static void WriteEntry(
        IBufferWriter<byte> output, AdminRequest request, TopicDescription topic, in EntityRuntimeInfo runtime, EntryForm form) =>
        WriteEntry(output, request, TopicXml.Table, topic, runtime, form);

    /// <summary>Writes a page of the list of queues.</summary>
    public static void WriteFeed(
        IBufferWriter<byte> output, AdminRequest request, in FeedPage page,
        IReadOnlyList<(QueueDescription Queue, EntityRuntimeInfo Runtime)> queues) =>
        WriteFeed(output, request, page, QueueXml.Table, "Queues", "queues", queues);

    /// <summary>Writes a page of the list of topics.</summary>
    public static void WriteFeed(
        IBufferWriter<byte> output, AdminRequest request, in FeedPage page,
        IReadOnlyList<(TopicDescription Topic, EntityRuntimeInfo Runtime)> topics) =>
        WriteFeed(output, request, page, TopicXml.Table, "Topics", "topics", topics);

    private static void WriteEntry<T>(
        IBufferWriter<byte> output, AdminRequest request, DescriptionTable<T> table, T entity, in EntityRuntimeInfo runtime,
        EntryForm form)
        where T : EntityDescription
    {
        using var writer = new AtomWriter(output);
        writer.StartEntry(
            request.Url, request.Url, entity.Name, request.NamespaceName,
            form == EntryForm.Update ? null : runtime.CreatedAt, runtime.UpdatedAt);
        table.Write(writer, new EntrySource<T>(entity, runtime, request.Host, form), request.ApiVersion);
        writer.EndEntry();
    }

    private static void WriteFeed<T>(
        IBufferWriter<byte> output, AdminRequest request, in FeedPage page, DescriptionTable<T> table, string title,
        string resource, IReadOnlyList<(T Description, EntityRuntimeInfo Runtime)> entities)
        where T : EntityDescription
    {
        var version = request.ApiVersion.ToText();
        using var writer = new AtomWriter(output);
        writer.StartFeed(title, request.Url, page.GetNextUrl(request, $"$Resources/{resource}", entities.Count), page.Now);
        foreach (var (entity, runtime) in entities)
        {
            var path = $"{EntityUrl.EscapeName(entity.Name)}?api-version={version}";
            writer.StartEntry(
                $"{request.Scheme}://{request.Host}/{path}", $"../{path}", entity.Name, request.NamespaceName,
                runtime.CreatedAt, runtime.UpdatedAt, request.Url);
            table.Write(writer, new EntrySource<T>(entity, runtime, request.Host, EntryForm.Get), request.ApiVersion);
            writer.EndEntry();
        }

        writer.End();
    }
}

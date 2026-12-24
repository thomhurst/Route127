using System.Buffers;
using System.Globalization;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>Writes the Atom XML that does not belong to one type of entity. Pure functions, so any thread can call them.</summary>
public static class NamespaceXml
{
    /// <summary>Writes the entry with the properties of the namespace.</summary>
    /// <param name="output">Receives the XML.</param>
    /// <param name="request">The request.</param>
    /// <param name="startedAt">When the server started, which stands for the times of the namespace.</param>
    /// <param name="now">The time of the response.</param>
    /// <param name="tier">The tier of the namespace.</param>
    public static void WriteNamespaceInfo(
        IBufferWriter<byte> output, AdminRequest request, DateTimeOffset startedAt, DateTimeOffset now,
        NamespaceTier tier = NamespaceTier.Standard)
    {
        using var writer = new AtomWriter(output);
        writer.StartEntry(request.Url, request.Url, request.NamespaceName, request.NamespaceName, published: null, now);
        writer.StartDescription("NamespaceInfo");
        writer.Write("CreatedTime", startedAt);
        writer.Write("MessagingSKU", tier == NamespaceTier.Premium ? "Premium" : "Standard");
        if (tier == NamespaceTier.Premium)
        {
            // The smallest number that a Premium namespace can have. Only that tier has them.
            writer.Write("MessagingUnits", 1);
        }

        writer.Write("ModifiedTime", startedAt);
        writer.Write("Name", request.NamespaceName);
        writer.Write("NamespaceType", "Messaging");
        writer.End();
        writer.EndEntry();
    }

    /// <summary>
    /// Writes the feed that the service returns, with status 200, for a queue or topic that does not exist. Every SDK reads it
    /// as "not found".
    /// </summary>
    /// <param name="output">Receives the XML.</param>
    /// <param name="id">Identifies the feed. Clients do not use it.</param>
    /// <param name="now">The time of the response.</param>
    public static void WriteMissingEntity(IBufferWriter<byte> output, Guid id, DateTimeOffset now)
    {
        using var writer = new AtomWriter(output);
        writer.WriteMissingEntityFeed(id, now);
    }

    /// <summary>Writes the body of an error.</summary>
    /// <param name="output">Receives the XML.</param>
    /// <param name="statusCode">The HTTP status code.</param>
    /// <param name="text">What went wrong. A space is added when it does not end with one.</param>
    /// <param name="trackingId">Identifies the request, for example a GUID followed by <c>_G0</c>.</param>
    /// <param name="systemTracker">What the request was for, for example <c>&lt;host&gt;:&lt;entity&gt;</c>.</param>
    /// <param name="now">The time of the response.</param>
    public static void WriteError(
        IBufferWriter<byte> output, int statusCode, string text, string trackingId, string systemTracker, DateTimeOffset now)
    {
        var separator = text is [.., ' '] ? "" : " ";
        using var writer = new AtomWriter(output);
        writer.WriteError(
            statusCode,
            string.Create(
                CultureInfo.InvariantCulture,
                $"{text}{separator}TrackingId:{trackingId}, SystemTracker:{systemTracker}, Timestamp:{now.UtcDateTime:yyyy-MM-dd'T'HH:mm:ss}"));
    }
}

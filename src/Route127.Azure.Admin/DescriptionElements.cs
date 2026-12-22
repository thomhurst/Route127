using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>Creates the elements that several types of description have, or that have a value of a common type.</summary>
internal static class DescriptionElements
{
    private const EntryForm NotInUpdate = EntryForm.Get | EntryForm.Create;

    public static DescriptionElement<T> Boolean<T>(string name, Func<T, bool?> get, Func<T, bool?, T> set) =>
        new(name, (writer, element, source) => writer.Write(element, Require(get(source.Description), element)))
        {
            Read = (description, reader) => set(description, reader.ReadBoolean()),
        };

    public static DescriptionElement<T> Int32<T>(string name, Func<T, int?> get, Func<T, int?, T> set) =>
        new(name, (writer, element, source) => writer.Write(element, Require(get(source.Description), element)))
        {
            Read = (description, reader) => set(description, reader.ReadInt32()),
        };

    public static DescriptionElement<T> Int64<T>(string name, Func<T, long?> get, Func<T, long?, T> set) =>
        new(name, (writer, element, source) => writer.Write(element, Require(get(source.Description), element)))
        {
            Read = (description, reader) => set(description, reader.ReadInt64()),
        };

    public static DescriptionElement<T> Duration<T>(string name, Func<T, TimeSpan?> get, Func<T, TimeSpan?, T> set) =>
        new(name, (writer, element, source) => writer.Write(element, Require(get(source.Description), element)))
        {
            Read = (description, reader) => set(description, reader.ReadDuration()),
        };

    /// <summary>An element that always has the same value. What a client sends is checked for its type and then ignored.</summary>
    public static DescriptionElement<T> Fixed<T>(string name, bool value) =>
        new(name, (writer, element, _) => writer.Write(element, value))
        {
            Read = (description, reader) =>
            {
                reader.ReadBoolean();

                return description;
            },
        };

    /// <summary>An element that is always false, because Route127 does not have the feature. A request for it is refused.</summary>
    public static DescriptionElement<T> Unsupported<T>(string name) =>
        new(name, (writer, element, _) => writer.Write(element, false))
        {
            Read = (description, reader) =>
            {
                if (reader.ReadBoolean() is true)
                {
                    reader.Fail(BrokerErrorCode.NotSupported, $"{name} is not supported by Route127.");
                }

                return description;
            },
        };

    /// <summary>The target of a forwarding setting, which the service returns as an absolute URI with its own host.</summary>
    public static DescriptionElement<T> ForwardingTarget<T>(string name, Func<T, string?> get, Func<T, string?, T> set) =>
        new(name, (writer, element, source) =>
        {
            if (get(source.Description) is { Length: > 0 } target)
            {
                writer.Write(element, $"sb://{source.Host}/{GetTargetPath(target)}");
            }
        })
        {
            Read = (description, reader) => set(description, reader.ReadString()),
        };

    public static DescriptionElement<T> DefaultMessageTimeToLive<T>()
        where T : EntityDescription =>
        Duration<T>(
            nameof(EntityDescription.DefaultMessageTimeToLive), e => e.DefaultMessageTimeToLive,
            (e, value) => (T)(e with { DefaultMessageTimeToLive = value }));

    public static DescriptionElement<T> AutoDeleteOnIdle<T>()
        where T : EntityDescription =>
        Duration<T>(
            nameof(EntityDescription.AutoDeleteOnIdle), e => e.AutoDeleteOnIdle,
            (e, value) => (T)(e with { AutoDeleteOnIdle = value }));

    public static DescriptionElement<T> EnableBatchedOperations<T>()
        where T : EntityDescription =>
        Boolean<T>(
            nameof(EntityDescription.EnableBatchedOperations), e => e.EnableBatchedOperations,
            (e, value) => (T)(e with { EnableBatchedOperations = value }));

    public static DescriptionElement<T> Status<T>()
        where T : EntityDescription =>
        new(
            nameof(EntityDescription.Status),
            (writer, element, source) => writer.Write(element, source.Description.Status ?? throw Missing(element)))
        {
            Read = (e, reader) => (T)(e with { Status = reader.ReadString() }),
        };

    public static DescriptionElement<T> UserMetadata<T>()
        where T : EntityDescription =>
        new(nameof(EntityDescription.UserMetadata), (writer, element, source) =>
        {
            if (source.Description.UserMetadata is { } text)
            {
                writer.Write(element, text);
            }
        })
        {
            Read = (e, reader) => (T)(e with { UserMetadata = reader.ReadString() }),
        };

    public static DescriptionElement<T> AuthorizationRules<T>()
        where T : EntityDescription =>
        new(
            nameof(EntityDescription.AuthorizationRules),
            (writer, element, source) => AuthorizationRuleXml.Write(writer, element, source.Description.AuthorizationRules))
        {
            Read = (e, reader) => (T)(e with { AuthorizationRules = AuthorizationRuleXml.Read(reader) }),
        };

    public static DescriptionElement<T> SizeInBytes<T>() =>
        new("SizeInBytes", (writer, element, source) => writer.Write(element, source.Runtime.SizeInBytes)) { Forms = NotInUpdate };

    public static DescriptionElement<T> CreatedAt<T>() =>
        new("CreatedAt", (writer, element, source) => writer.Write(element, source.Runtime.CreatedAt)) { Forms = NotInUpdate };

    /// <summary>The time of the last change. The response to an update does not have it, and says so with the first date.</summary>
    public static DescriptionElement<T> UpdatedAt<T>() =>
        new("UpdatedAt", (writer, element, source) =>
            writer.Write(element, source.Form == EntryForm.Update ? default : source.Runtime.UpdatedAt));

    public static DescriptionElement<T> AccessedAt<T>() =>
        new("AccessedAt", (writer, element, source) => writer.Write(element, source.Runtime.AccessedAt)) { Forms = EntryForm.Get };

    /// <param name="prefix">The prefix for the namespace of the counts in a single entry.</param>
    public static DescriptionElement<T> CountDetails<T>(string prefix = "d2p1") =>
        new("CountDetails", (writer, element, source) =>
        {
            var used = source.IsInFeed ? "d2p1" : prefix;
            writer.StartCounts(element, used);
            writer.WriteCount(used, "ActiveMessageCount", source.Runtime.ActiveMessageCount);
            writer.WriteCount(used, "DeadLetterMessageCount", source.Runtime.DeadLetterMessageCount);
            writer.WriteCount(used, "ScheduledMessageCount", source.Runtime.ScheduledMessageCount);
            writer.WriteCount(used, "TransferMessageCount", source.Runtime.TransferMessageCount);
            writer.WriteCount(used, "TransferDeadLetterMessageCount", source.Runtime.TransferDeadLetterMessageCount);
            writer.End();
        })
        {
            Forms = EntryForm.Get,
        };

    public static DescriptionElement<T> EntityAvailabilityStatus<T>() =>
        new("EntityAvailabilityStatus", (writer, element, _) => writer.Write(element, "Available"));

    private static T Require<T>(T? value, string name)
        where T : struct => value ?? throw Missing(name);

    /// <summary>A defect of the caller: leaving the element out instead would break clients.</summary>
    private static ArgumentException Missing(string name) => new($"The description has no value for {name}.");

    private static string GetTargetPath(string target)
    {
        var scheme = target.IndexOf("://", StringComparison.Ordinal);
        if (scheme < 0)
        {
            return EntityUrl.EscapeName(target);
        }

        // Keeps the encoding of the client, so that it gets back the path that it sent.
        var authority = target.AsSpan(scheme + 3);
        var path = authority.IndexOf('/');

        return path < 0 ? "" : authority[(path + 1)..].ToString();
    }
}

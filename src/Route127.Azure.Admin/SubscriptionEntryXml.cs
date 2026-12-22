using System.Buffers;
using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>What the body of a request says about a subscription.</summary>
/// <param name="Subscription">The subscription. Null in a property means "not supplied".</param>
/// <param name="DefaultRule">The first rule, or null when the request has none. Only for a create.</param>
public sealed record SubscriptionEntry(SubscriptionDescription Subscription, RuleDescription? DefaultRule);

/// <summary>Reads and writes the Atom XML of subscriptions and their rules.</summary>
/// <remarks>
/// Pure functions, so any thread can call them. A subscription that is written must have every value set, as results of
/// <see cref="INamespaceManager"/> have. Anything else is a defect of the caller and throws <see cref="ArgumentException"/>.
/// </remarks>
public static class SubscriptionEntryXml
{
    /// <summary>Reads the body of a request that creates or changes a subscription.</summary>
    /// <param name="body">The body. The caller limits its size.</param>
    /// <param name="topicName">The name of the topic in the path of the request.</param>
    /// <param name="name">The name of the subscription in the path of the request.</param>
    /// <param name="version">The version that the client asked for.</param>
    /// <returns>
    /// The subscription, or an error. The detail of an error is the text that follows the sub-code <c>40000</c> in the response.
    /// The values are not validated.
    /// </returns>
    public static BrokerResult<SubscriptionEntry> ReadSubscription(
        ReadOnlyMemory<byte> body, string topicName, string name, AdminApiVersion version) =>
        DescriptionReader.Read(body, SubscriptionXml.Table.Name, reader =>
        {
            if (reader.Name != SubscriptionXml.Table.Name)
            {
                return null;
            }

            RuleDescription? defaultRule = null;
            var hasDefaultRule = false;
            var subscription = SubscriptionXml.Table.Read(
                reader, new SubscriptionDescription(topicName, name), version, other =>
                {
                    if (other.Name != SubscriptionXml.DefaultRule)
                    {
                        return false;
                    }

                    if (hasDefaultRule)
                    {
                        // One of the two would be lost.
                        other.FailRequest($"The element '{SubscriptionXml.DefaultRule}' occurs more than once.");

                        return true;
                    }

                    hasDefaultRule = true;
                    defaultRule = other.SkipNil() ? null : RuleXml.Read(other, name: null);

                    return true;
                });

            return new SubscriptionEntry(subscription, defaultRule);
        });

    /// <summary>Reads the body of a request that creates or changes a rule.</summary>
    /// <param name="body">The body. The caller limits its size.</param>
    /// <param name="name">The name in the path of the request. The one in the body repeats it, and is ignored.</param>
    /// <returns>
    /// The rule, or an error like that of <see cref="ReadSubscription"/>. The values and expressions are not validated.
    /// </returns>
    public static BrokerResult<RuleDescription> ReadRule(ReadOnlyMemory<byte> body, string name) =>
        DescriptionReader.Read(body, RuleXml.Name, reader => reader.Name == RuleXml.Name ? RuleXml.Read(reader, name) : null);

    /// <summary>Writes the entry of a subscription.</summary>
    public static void WriteEntry(
        IBufferWriter<byte> output, AdminRequest request, SubscriptionDescription subscription, in EntityRuntimeInfo runtime,
        EntryForm form)
    {
        using var writer = new AtomWriter(output);
        StartEntry(writer, request, subscription.Name, runtime.CreatedAt, runtime.UpdatedAt, form);
        SubscriptionXml.Table.Write(
            writer, new EntrySource<SubscriptionDescription>(subscription, runtime, request.Host, form), request.ApiVersion);
        writer.EndEntry();
    }

    /// <summary>Writes the entry of a rule.</summary>
    public static void WriteEntry(IBufferWriter<byte> output, AdminRequest request, RuleDescription rule, EntryForm form)
    {
        using var writer = new AtomWriter(output);
        StartEntry(writer, request, rule.Name, rule.CreatedAt, rule.CreatedAt, form);
        RuleXml.Write(writer, rule, form, isInFeed: false);
        writer.EndEntry();
    }

    /// <summary>Writes a page of the list of subscriptions of a topic.</summary>
    public static void WriteFeed(
        IBufferWriter<byte> output, AdminRequest request, in FeedPage page, string topicName,
        IReadOnlyList<(SubscriptionDescription Subscription, EntityRuntimeInfo Runtime)> subscriptions)
    {
        var parent = EntityUrl.EscapeName(topicName);
        using var writer = new AtomWriter(output);
        StartFeed(writer, request, page, parent, "Subscriptions", subscriptions.Count);
        foreach (var (subscription, runtime) in subscriptions)
        {
            StartFeedEntry(
                writer, request, parent, "Subscriptions", subscription.Name, runtime.CreatedAt, runtime.UpdatedAt);
            SubscriptionXml.Table.Write(
                writer,
                new EntrySource<SubscriptionDescription>(subscription, runtime, request.Host, EntryForm.Get, IsInFeed: true),
                request.ApiVersion);
            writer.EndEntry();
        }

        writer.End();
    }

    /// <summary>Writes a page of the list of rules of a subscription.</summary>
    public static void WriteFeed(
        IBufferWriter<byte> output, AdminRequest request, in FeedPage page, string topicName, string subscriptionName,
        IReadOnlyList<RuleDescription> rules)
    {
        var parent = $"{EntityUrl.EscapeName(topicName)}/Subscriptions/{EntityUrl.EscapeName(subscriptionName)}";
        using var writer = new AtomWriter(output);
        StartFeed(writer, request, page, parent, "Rules", rules.Count);
        foreach (var rule in rules)
        {
            StartFeedEntry(writer, request, parent, "Rules", rule.Name, rule.CreatedAt, rule.CreatedAt);
            RuleXml.Write(writer, rule, EntryForm.Get, isInFeed: true);
            writer.EndEntry();
        }

        writer.End();
    }

    private static void StartEntry(
        AtomWriter writer, AdminRequest request, string name, DateTimeOffset created, DateTimeOffset updated, EntryForm form)
    {
        // Only the response to a get has this scheme.
        var url = form == EntryForm.Get ? $"sb://{request.Host}{request.Target}" : request.Url;
        writer.StartEntry(url, url, name, author: null, created, updated);
    }

    private static void StartFeed(
        AtomWriter writer, AdminRequest request, in FeedPage page, string parent, string collection, int count) =>
        writer.StartFeed(collection, request.Url, page.GetNextUrl(request, $"{parent}/{collection}", count), page.Now);

    private static void StartFeedEntry(
        AtomWriter writer, AdminRequest request, string parent, string collection, string name, DateTimeOffset created,
        DateTimeOffset updated)
    {
        // JavaScript splits the id at "/Subscriptions/" and "/Rules/", with these capital letters.
        var path = $"{collection}/{EntityUrl.EscapeName(name)}?api-version={request.ApiVersion.ToText()}";
        writer.StartEntry(
            $"{request.Scheme}://{request.Host}/{parent}/{path}", path, name, author: null, created, updated, request.Url);
    }
}

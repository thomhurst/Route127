using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>
/// The subscriptions of a topic, at <c>/{topic}/Subscriptions</c>, and one of them, at <c>/{topic}/Subscriptions/{name}</c>.
/// </summary>
internal sealed class SubscriptionResource : IAdminResource
{
    public AdminHttpResponse? Handle(AdminCall call) => SubscriptionPath.TryParse(call.Path, out var path)
        ? (path.Kind, call.Method) switch
        {
            (SubscriptionPathKind.Subscriptions, "GET") => List(call, path),
            (SubscriptionPathKind.Subscription, "GET") => Get(call, path),
            (SubscriptionPathKind.Subscription, "PUT") => Put(call, path),
            (SubscriptionPathKind.Subscription, "DELETE") => Delete(call, path),
            _ => null,
        }
        : null;

    /// <summary>Returns the last change of the topic, which is the <c>ETag</c> of everything below it.</summary>
    public static DateTimeOffset? GetTopicUpdatedAt(AdminCall call, in SubscriptionPath path) =>
        call.Namespaces.GetRuntimeInfo(path.Topic)?.UpdatedAt;

    private static AdminHttpResponse List(AdminCall call, SubscriptionPath path) => call.Page(
        (skip, top) => call.Namespaces.ListSubscriptions(path.Topic, skip, top)
            .Select(subscription => (subscription, GetRuntimeInfo(call, path.Topic, subscription.Name)))
            .ToArray(),
        (output, page, subscriptions) => SubscriptionEntryXml.WriteFeed(output, call.Request, page, path.Topic, subscriptions),
        GetTopicUpdatedAt(call, path),
        ifEmpty: () => call.Namespaces.GetTopic(path.Topic) is null ? call.MissingEntity() : null);

    private static AdminHttpResponse Get(AdminCall call, in SubscriptionPath path) =>
        call.Namespaces.GetSubscription(path.Topic, path.Subscription) is { } subscription
            ? Entry(call, 200, path, subscription, EntryForm.Get)
            : SubscriptionErrors.Missing(call, path);

    private static AdminHttpResponse Put(AdminCall call, in SubscriptionPath path)
    {
        var request = SubscriptionEntryXml.ReadSubscription(call.Body, path.Topic, path.Subscription, call.Request.ApiVersion);
        if (!request.IsSuccess)
        {
            return call.Refused(request.Error);
        }

        var (description, defaultRule) = request.Value;
        if (call.IsUpdate && defaultRule is not null)
        {
            // The Go SDK sends one when the application sets it. The rules would stay as they are, so do not accept it silently.
            return call.Error(
                400, "SubCode=40000. Bad Request. DefaultRuleDescription is only for a new subscription. Change its rules instead. ");
        }

        var result = call.IsUpdate
            ? call.Namespaces.UpdateSubscription(description)
            : call.Namespaces.CreateSubscription(description, defaultRule);

        return !result.IsSuccess ? SubscriptionErrors.Refused(call, path, result.Error)
            : call.IsUpdate ? Entry(call, 200, path, result.Value, EntryForm.Update)
            : Entry(call, 201, path, result.Value, EntryForm.Create);
    }

    private static AdminHttpResponse Delete(AdminCall call, in SubscriptionPath path)
    {
        var updatedAt = GetTopicUpdatedAt(call, path);
        var error = call.Namespaces.DeleteSubscription(path.Topic, path.Subscription);

        return error.IsSuccess ? AdminCall.Deleted(updatedAt) : SubscriptionErrors.DeleteRefused(call, path, error);
    }

    private static AdminHttpResponse Entry(
        AdminCall call, int statusCode, in SubscriptionPath path, SubscriptionDescription subscription, EntryForm form)
    {
        var runtime = EntityResource.GetRuntimeInfo(call, path.SubscriptionEntity);

        return call.Entry(
            statusCode, GetTopicUpdatedAt(call, path),
            output => SubscriptionEntryXml.WriteEntry(output, call.Request, subscription, runtime, form));
    }

    private static EntityRuntimeInfo GetRuntimeInfo(AdminCall call, string topic, string subscription) =>
        EntityResource.GetRuntimeInfo(
            call, new SubscriptionPath(SubscriptionPathKind.Subscription, topic, subscription).SubscriptionEntity);
}

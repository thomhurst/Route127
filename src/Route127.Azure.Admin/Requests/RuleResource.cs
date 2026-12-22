using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>
/// The rules of a subscription, at <c>/{topic}/Subscriptions/{subscription}/Rules</c>, and one of them, at
/// <c>/{topic}/Subscriptions/{subscription}/Rules/{name}</c>.
/// </summary>
internal sealed class RuleResource : IAdminResource
{
    public AdminHttpResponse? Handle(AdminCall call) => SubscriptionPath.TryParse(call.Path, out var path)
        ? (path.Kind, call.Method) switch
        {
            (SubscriptionPathKind.Rules, "GET") => List(call, path),
            (SubscriptionPathKind.Rule, "GET") => Get(call, path),
            (SubscriptionPathKind.Rule, "PUT") => Put(call, path),
            (SubscriptionPathKind.Rule, "DELETE") => Delete(call, path),
            _ => null,
        }
        : null;

    private static AdminHttpResponse List(AdminCall call, SubscriptionPath path) => call.Page(
        (skip, top) => call.Namespaces.ListRules(path.Topic, path.Subscription, skip, top),
        (output, page, rules) =>
            SubscriptionEntryXml.WriteFeed(output, call.Request, page, path.Topic, path.Subscription, rules),
        SubscriptionResource.GetTopicUpdatedAt(call, path),
        ifEmpty: () => call.Namespaces.GetSubscription(path.Topic, path.Subscription) is null
            ? SubscriptionErrors.Missing(call, path)
            : null);

    private static AdminHttpResponse Get(AdminCall call, in SubscriptionPath path) =>
        call.Namespaces.GetRule(path.Topic, path.Subscription, path.Rule) is { } rule
            ? Entry(call, 200, path, rule, EntryForm.Get)
            : SubscriptionErrors.Missing(call, path);

    private static AdminHttpResponse Put(AdminCall call, in SubscriptionPath path)
    {
        var request = SubscriptionEntryXml.ReadRule(call.Body, path.Rule);
        if (!request.IsSuccess)
        {
            return call.Refused(request.Error);
        }

        var rule = request.Value;
        var error = call.IsUpdate
            ? call.Namespaces.UpdateRule(path.Topic, path.Subscription, rule)
            : call.Namespaces.CreateRule(path.Topic, path.Subscription, rule);
        if (!error.IsSuccess)
        {
            return SubscriptionErrors.Refused(call, path, error);
        }

        // The response has the filter and action of this request, even when somebody has just replaced or deleted the rule.
        var stored = call.Namespaces.GetRule(path.Topic, path.Subscription, path.Rule);
        rule = rule with { Name = stored?.Name ?? rule.Name, CreatedAt = stored?.CreatedAt ?? call.Now };

        return call.IsUpdate
            ? Entry(call, 200, path, rule, EntryForm.Update)
            : Entry(call, 201, path, rule, EntryForm.Create);
    }

    private static AdminHttpResponse Delete(AdminCall call, in SubscriptionPath path)
    {
        var updatedAt = SubscriptionResource.GetTopicUpdatedAt(call, path);
        var error = call.Namespaces.DeleteRule(path.Topic, path.Subscription, path.Rule);

        return error.IsSuccess ? AdminCall.Deleted(updatedAt) : SubscriptionErrors.DeleteRefused(call, path, error);
    }

    private static AdminHttpResponse Entry(
        AdminCall call, int statusCode, in SubscriptionPath path, RuleDescription rule, EntryForm form) =>
        call.Entry(
            statusCode, SubscriptionResource.GetTopicUpdatedAt(call, path),
            output => SubscriptionEntryXml.WriteEntry(output, call.Request, rule, form));
}

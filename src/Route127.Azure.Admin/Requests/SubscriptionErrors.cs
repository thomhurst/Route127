using Route127.Azure.Broker;

namespace Route127.Azure.Admin;

/// <summary>The errors about subscriptions and rules. The service words them differently from those about queues and topics.</summary>
internal static class SubscriptionErrors
{
    /// <summary>The two spaces at the end are in the recorded responses.</summary>
    private const string More = "To know more visit https://aka.ms/sbResourceMgrExceptions.  ";

    /// <summary>Returns the response to a <c>GET</c> of something that does not exist, or that is below something that does not.</summary>
    public static AdminHttpResponse Missing(AdminCall call, in SubscriptionPath path) =>
        HasTopic(call, path) ? NotFound(call, GetName(call, path)) : call.MissingEntity();

    /// <summary>Translates a refusal of a create or an update.</summary>
    public static AdminHttpResponse Refused(AdminCall call, in SubscriptionPath path, BrokerError error)
    {
        switch (error.Code)
        {
            case BrokerErrorCode.EntityAlreadyExists:
                return Error(call, 409, $"The messaging entity '{GetName(call, path)}' already exists. {More}");
            case BrokerErrorCode.EntityNotFound when !HasTopic(call, path):
                return call.Error(
                    404, "The incoming request is not recognized as a namespace policy put request. To know more visit https://aka.ms/sbResourceMgrExceptions. ");
            case BrokerErrorCode.EntityNotFound:
                // A rule can also be refused because its subscription does not exist.
                var missing = path.Kind == SubscriptionPathKind.Rule && call.Namespaces.GetSubscription(path.Topic, path.Subscription) is null
                    ? path with { Kind = SubscriptionPathKind.Subscription }
                    : path;

                return NotFound(call, GetName(call, missing));
            case BrokerErrorCode.ForwardingTargetNotFound or BrokerErrorCode.QuotaExceeded or BrokerErrorCode.ServerBusy
                or BrokerErrorCode.InternalError:
                return call.Refused(error);
            default:
                // Unlike for a queue, the service sends no sub-code here.
                return call.Error(400, error.Detail ?? "");
        }
    }

    /// <summary>Translates a refusal of a delete.</summary>
    public static AdminHttpResponse DeleteRefused(AdminCall call, in SubscriptionPath path, BrokerError error) =>
        error.Code != BrokerErrorCode.EntityNotFound ? Refused(call, path, error)
        : !HasTopic(call, path) ? call.NothingToDelete()
        : path.Kind == SubscriptionPathKind.Rule ? NotFound(call, GetName(call, path).ToUpperInvariant())
        : Error(call, 404, $"The messaging entity '{GetName(call, path)}' could not be found. {More}");

    private static AdminHttpResponse NotFound(AdminCall call, string name) => Error(call, 404, $"Entity '{name}' was not found. {More}");

    private static AdminHttpResponse Error(AdminCall call, int statusCode, string text) =>
        call.Error(statusCode, text, systemTracker: AdminCall.NoSystemTracker);

    private static bool HasTopic(AdminCall call, in SubscriptionPath path) => call.Namespaces.GetTopic(path.Topic) is not null;

    private static string GetName(AdminCall call, in SubscriptionPath path)
    {
        var subscription = $"{call.Request.NamespaceName}:Topic:{path.Topic}|{path.Subscription}";

        return path.Kind == SubscriptionPathKind.Rule ? $"{subscription}|{path.Rule}" : subscription;
    }
}

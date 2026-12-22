using Route127.Azure.Broker;
using Route127.Azure.Protocol.Rules;

namespace Route127.Azure.Protocol.Management;

/// <summary>Removes a rule from a subscription. The default rule is like any other.</summary>
internal sealed class RemoveRuleOperation(INamespaceManager namespaceManager) : IManagementOperation
{
    /// <inheritdoc/>
    public string Name => "com.microsoft:remove-rule";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Remove(in request));

    private ManagementResult Remove(scoped in ManagementRequest request)
    {
        if (!SubscriptionName.TryGet(request.Entity, out var subscription, out var error)
            || !request.Body.TryReadRequiredText("rule-name"u8, out var name, out error))
        {
            return error;
        }

        if (RuleDescriptionReader.CheckName(name) is { } reason)
        {
            return new BrokerError(BrokerErrorCode.InvalidArgument, reason);
        }

        error = namespaceManager.DeleteRule(subscription.Topic, subscription.Subscription, name);
        return error.Code == BrokerErrorCode.EntityNotFound
            ? ManagementResult.Failed(error, subscription.GetRulePath(name))
            : error;
    }
}

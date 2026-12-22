using Route127.Azure.Broker;
using Route127.Azure.Protocol.Rules;

namespace Route127.Azure.Protocol.Management;

/// <summary>Adds a rule to a subscription.</summary>
internal sealed class AddRuleOperation(INamespaceManager namespaceManager) : IManagementOperation
{
    /// <inheritdoc/>
    public string Name => "com.microsoft:add-rule";

    /// <inheritdoc/>
    public ValueTask<ManagementResult> ExecuteAsync(scoped in ManagementRequest request, CancellationToken ct) => new(Add(in request));

    private ManagementResult Add(scoped in ManagementRequest request)
    {
        if (!SubscriptionName.TryGet(request.Entity, out var subscription, out var error))
        {
            return error;
        }

        // The reader treats null like a missing value, and explains both.
        request.Body.TryFind("rule-name"u8, out var name);
        request.Body.TryFind("rule-description"u8, out var description);
        var rule = RuleDescriptionReader.Read(name, description);
        if (!rule.IsSuccess)
        {
            return rule.Error;
        }

        error = namespaceManager.CreateRule(subscription.Topic, subscription.Subscription, rule.Value);

        // When something is not found, it is the subscription. A JavaScript test requires that the text for a name that is in
        // use ends with that name.
        // https://github.com/Azure/azure-sdk-for-js/blob/e280a953df3c08ff06a810cb9d1320421d6604ee/sdk/servicebus/service-bus/test/public/ruleManager.spec.ts#L273
        return error.Code == BrokerErrorCode.EntityAlreadyExists
            ? ManagementResult.Failed(error, subscription.GetRulePath(rule.Value.Name))
            : error;
    }
}

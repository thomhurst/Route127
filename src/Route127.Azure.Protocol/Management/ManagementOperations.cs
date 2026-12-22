using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>The operations that the <c>$management</c> nodes support.</summary>
internal static class ManagementOperations
{
    /// <summary>Creates one instance of each operation. A new operation needs one line here.</summary>
    /// <param name="namespaceManager">Stores the rules of the broker whose entities the handler finds.</param>
    public static IManagementOperation[] CreateAll(INamespaceManager namespaceManager) =>
    [
        new PeekMessageOperation(),
        new RenewLockOperation(),
        new UpdateDispositionOperation(),
        new ReceiveBySequenceNumberOperation(),
        new CancelScheduledMessageOperation(),
        new AddRuleOperation(namespaceManager),
        new RemoveRuleOperation(namespaceManager),
        new EnumerateRulesOperation(namespaceManager),
    ];
}

using Route127.Azure.Broker;

namespace Route127.Azure.Protocol.Management;

/// <summary>The operations that the <c>$management</c> nodes support.</summary>
internal static class ManagementOperations
{
    /// <summary>Creates one instance of each operation. A new operation needs one line here.</summary>
    /// <param name="namespaceManager">Has the settings and rules of the broker whose entities the handler finds.</param>
    /// <param name="sessionLinks">Finds the session links of the same broker.</param>
    public static IManagementOperation[] CreateAll(INamespaceManager namespaceManager, ISessionLinkFinder sessionLinks) =>
    [
        new PeekMessageOperation(),
        new RenewLockOperation(),
        new UpdateDispositionOperation(),
        new ReceiveBySequenceNumberOperation(),
        new ScheduleMessageOperation(),
        new CancelScheduledMessageOperation(),
        new BatchDeleteOperation(),
        new AddRuleOperation(namespaceManager),
        new RemoveRuleOperation(namespaceManager),
        new EnumerateRulesOperation(namespaceManager),
        new RenewSessionLockOperation(sessionLinks),
        new GetSessionStateOperation(sessionLinks),
        new SetSessionStateOperation(sessionLinks),
        new GetMessageSessionsOperation(),
    ];
}

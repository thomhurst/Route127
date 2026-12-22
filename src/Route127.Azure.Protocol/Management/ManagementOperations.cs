namespace Route127.Azure.Protocol.Management;

/// <summary>The operations that the <c>$management</c> nodes support.</summary>
internal static class ManagementOperations
{
    /// <summary>Creates one instance of each operation. A new operation needs one line here.</summary>
    public static IManagementOperation[] CreateAll() =>
    [
        new PeekMessageOperation(),
        new RenewLockOperation(),
        new UpdateDispositionOperation(),
    ];
}

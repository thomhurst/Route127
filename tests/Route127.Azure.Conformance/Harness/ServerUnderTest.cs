namespace Route127.Azure.Conformance.Harness;

/// <summary>Starts the server that the tests share: here, a container.</summary>
internal static class ServerUnderTest
{
    /// <summary>Fails when no server can start, before the first test.</summary>
    public static async Task CheckAsync(CancellationToken cancellationToken)
    {
        await Route127Image.RequireAsync(Route127Image.Name, cancellationToken);
        await ToolsImage.FetchAsync(cancellationToken);
    }

    public static async Task<IServerUnderTest> StartAsync(bool isPremium) => await Route127Container.StartSharedAsync(isPremium
        ? new()
        {
            // The default budget is then 307 MB, so that a message of 100 MB fits beside what a test before it left. MemoryLimitTests
            // has the smallest container.
            MemoryLimitInBytes = 1024 * 1024 * 1024,
            Environment = new Dictionary<string, string> { ["ROUTE127_TIER"] = "Premium" },
        }
        : new());
}

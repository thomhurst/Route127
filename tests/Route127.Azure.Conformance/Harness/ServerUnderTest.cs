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

    public static async Task<IServerUnderTest> StartAsync() => await Route127Container.StartSharedAsync(new());
}

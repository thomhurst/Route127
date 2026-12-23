using System.Text.Json;

namespace Route127.Azure.Server.Tests;

public class ThreadPoolSettingTests
{
    /// <summary>
    /// Native AOT compiles the same options into the executable. docs/performance.md has the measurements:
    /// https://github.com/thomhurst/Route127/issues/246.
    /// </summary>
    [Test]
    public async Task Idle_threads_of_the_server_do_not_spin()
    {
        var path = Path.Combine(AppContext.BaseDirectory, "route127-azure.runtimeconfig.json");
        using var config = JsonDocument.Parse(await File.ReadAllTextAsync(path));

        var limit = config.RootElement
            .GetProperty("runtimeOptions")
            .GetProperty("configProperties")
            .GetProperty("System.Threading.ThreadPool.UnfairSemaphoreSpinLimit");

        await Assert.That(limit.GetInt32()).IsEqualTo(0);
    }
}

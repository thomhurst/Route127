using Microsoft.Extensions.Logging.Abstractions;

namespace Route127.Azure.Server.Tests;

public class ServerCommandTests
{
    /// <summary>The library leaves it off: https://github.com/thomhurst/Route127/issues/183.</summary>
    [Test]
    public async Task Container_gives_memory_back_after_a_load_peak()
    {
        var options = ServerCommand.CreateOptions(EmulatorPorts.DefaultHttp, null, NullLoggerFactory.Instance, _ => { });

        await Assert.That(options.TrimMemory).IsTrue();
        await Assert.That(new EmulatorServerOptions().TrimMemory).IsFalse();
    }
}

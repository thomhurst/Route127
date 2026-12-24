using Microsoft.Extensions.Logging.Abstractions;
using Route127.Azure.Broker;
using Route127.Azure.Tls;

namespace Route127.Azure.Server.Tests;

public class ServerCommandTests
{
    /// <summary>The library leaves it off: https://github.com/thomhurst/Route127/issues/183.</summary>
    [Test]
    public async Task Container_gives_memory_back_after_a_load_peak()
    {
        var options = CreateOptions(new TlsSettings(null, TlsSettings.DefaultPort));

        await Assert.That(options.TrimMemory).IsTrue();
        await Assert.That(new EmulatorServerOptions().TrimMemory).IsFalse();
    }

    [Test]
    public async Task Tls_settings_reach_the_server()
    {
        var tls = new TlsOptions { SelfSigned = true };

        var options = CreateOptions(new TlsSettings(tls, 443));

        await Assert.That(options.Tls).IsSameReferenceAs(tls);
        await Assert.That(options.TlsPort).IsEqualTo(443);
    }

    [Test]
    public async Task Tier_reaches_the_server()
    {
        var tls = new TlsSettings(null, TlsSettings.DefaultPort);

        await Assert.That(CreateOptions(tls).Tier).IsEqualTo(NamespaceTier.Standard);
        await Assert.That(CreateOptions(tls, NamespaceTier.Premium).Tier).IsEqualTo(NamespaceTier.Premium);
    }

    private static EmulatorServerOptions CreateOptions(TlsSettings tls, NamespaceTier tier = NamespaceTier.Standard) =>
        ServerCommand.CreateOptions(EmulatorPorts.DefaultHttp, null, tier, tls, NullLoggerFactory.Instance, _ => { });
}

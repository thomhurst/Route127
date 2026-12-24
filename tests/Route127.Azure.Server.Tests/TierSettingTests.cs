using Route127.Azure.Broker;

namespace Route127.Azure.Server.Tests;

public class TierSettingTests
{
    [Test]
    [Arguments(null, NamespaceTier.Standard)]
    [Arguments("", NamespaceTier.Standard)]
    [Arguments("Standard", NamespaceTier.Standard)]
    [Arguments("Premium", NamespaceTier.Premium)]
    [Arguments("pREMIUM", NamespaceTier.Premium)]
    public async Task Accepts_each_tier_in_any_case_and_defaults_to_Standard(string? value, NamespaceTier expected)
    {
        var accepted = TierSetting.TryParse(value, out var tier, out var error);

        await Assert.That(accepted).IsTrue();
        await Assert.That(tier).IsEqualTo(expected);
        await Assert.That(error).IsNull();
    }

    [Test]
    [Arguments("Basic")]
    [Arguments("1")]
    [Arguments(" ")]
    [Arguments("Standard,Premium")]
    public async Task Rejects_anything_else_and_names_the_allowed_values(string value)
    {
        var accepted = TierSetting.TryParse(value, out _, out var error);

        await Assert.That(accepted).IsFalse();
        await Assert.That(error).IsEqualTo($"ROUTE127_TIER must be one of Standard, Premium, but it is '{value}'.");
    }
}

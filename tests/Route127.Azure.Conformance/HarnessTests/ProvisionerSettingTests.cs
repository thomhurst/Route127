using Route127.Azure.Conformance.Harness;

namespace Route127.Azure.Conformance.HarnessTests;

public sealed class ProvisionerSettingTests
{
    [Test]
    [Arguments(null)]
    [Arguments("")]
    [Arguments("Config")]
    public async Task Config_is_the_default(string? value) =>
        await Assert.That(ProvisionerSetting.Parse(value)).IsEqualTo(ProvisionerKind.Config);

    [Test]
    public async Task Admin_names_the_issue_that_adds_it() =>
        await Assert.That(() => ProvisionerSetting.Parse("Admin"))
            .Throws<NotSupportedException>()
            .WithMessageContaining("#36");

    [Test]
    [Arguments("admin")]
    [Arguments("Azure")]
    [Arguments("1")]
    public async Task Another_value_names_the_variable(string value) =>
        await Assert.That(() => ProvisionerSetting.Parse(value))
            .Throws<ArgumentException>()
            .WithMessageContaining($"ROUTE127_TEST_PROVISIONER must be 'Config' or 'Admin', but it is '{value}'");
}

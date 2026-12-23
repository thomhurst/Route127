namespace Route127.Azure.Server.Tests;

public class MemoryBudgetSettingTests
{
    private const long Available = 384 * 1024 * 1024;

    [Test]
    [Arguments(null, null)]
    [Arguments("", null)]
    [Arguments("1", 1L)]
    [Arguments("384", 384L)]
    public async Task Accepts_a_part_of_the_available_memory(string? value, long? expectedMegabytes)
    {
        var accepted = MemoryBudgetSetting.TryParse(value, Available, out var budget, out var error);

        await Assert.That(accepted).IsTrue();
        await Assert.That(budget).IsEqualTo(expectedMegabytes * 1024 * 1024);
        await Assert.That(error).IsNull();
    }

    [Test]
    [Arguments("0")]
    [Arguments("385")]
    [Arguments("99999999999999999999")]
    [Arguments("-1")]
    [Arguments("1.5")]
    [Arguments(" ")]
    [Arguments("100MB")]
    public async Task Rejects_anything_else(string value)
    {
        var accepted = MemoryBudgetSetting.TryParse(value, Available, out var budget, out var error);

        await Assert.That(accepted).IsFalse();
        await Assert.That(budget).IsNull();
        await Assert.That(error).IsEqualTo(
            $"ROUTE127_MEMORY_BUDGET_MB must be a whole number from 1 to 384, the available memory in MB, but it is '{value}'.");
    }
}

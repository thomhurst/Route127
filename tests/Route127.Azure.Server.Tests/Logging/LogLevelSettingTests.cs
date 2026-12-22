using Microsoft.Extensions.Logging;
using Route127.Azure.Server.Logging;

namespace Route127.Azure.Server.Tests.Logging;

public class LogLevelSettingTests
{
    [Test]
    [Arguments(null, LogLevel.Information)]
    [Arguments("", LogLevel.Information)]
    [Arguments("Trace", LogLevel.Trace)]
    [Arguments("trace", LogLevel.Trace)]
    [Arguments("DEBUG", LogLevel.Debug)]
    [Arguments("information", LogLevel.Information)]
    [Arguments("wArNiNg", LogLevel.Warning)]
    [Arguments("Error", LogLevel.Error)]
    [Arguments("NONE", LogLevel.None)]
    public async Task Accepts_each_level_in_any_case_and_defaults_to_Information(string? value, LogLevel expected)
    {
        var accepted = LogLevelSetting.TryParse(value, out var level, out var error);

        await Assert.That(accepted).IsTrue();
        await Assert.That(level).IsEqualTo(expected);
        await Assert.That(error).IsNull();
    }

    [Test]
    [Arguments("verbose")]
    [Arguments("2")]
    [Arguments(" ")]
    [Arguments("Debug,Error")]
    [Arguments("Critical")]
    public async Task Rejects_anything_else_and_names_the_allowed_values(string value)
    {
        var accepted = LogLevelSetting.TryParse(value, out _, out var error);

        await Assert.That(accepted).IsFalse();
        await Assert.That(error).IsEqualTo(
            $"ROUTE127_LOG_LEVEL must be one of Trace, Debug, Information, Warning, Error, None, but it is '{value}'.");
    }
}

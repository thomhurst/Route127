namespace Route127.Azure.Server.Tests;

public class EmulatorPortsTests
{
    [Test]
    [Arguments(null, 5300)]
    [Arguments("", 5300)]
    [Arguments("1", 1)]
    [Arguments("8088", 8088)]
    [Arguments("65535", 65535)]
    public async Task Accepts_a_port_and_defaults_to_5300(string? value, int expected)
    {
        var accepted = EmulatorPorts.TryParseHttpPort(value, out var port, out var error);

        await Assert.That(accepted).IsTrue();
        await Assert.That(port).IsEqualTo(expected);
        await Assert.That(error).IsNull();
    }

    [Test]
    [Arguments("0")]
    [Arguments("65536")]
    [Arguments("99999999999")]
    [Arguments("-1")]
    [Arguments(" ")]
    [Arguments("abc")]
    [Arguments("5672")]
    public async Task Rejects_anything_else(string value)
    {
        var accepted = EmulatorPorts.TryParseHttpPort(value, out _, out var error);

        await Assert.That(accepted).IsFalse();
        await Assert.That(error).Contains(EmulatorPorts.HttpPortVariable).And.Contains($"'{value}'");
    }
}

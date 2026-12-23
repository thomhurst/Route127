using Route127.Logging;

namespace Route127.Amqp.Server.Tests;

public class LogTextTests
{
    [Test]
    [Arguments("orders/$DeadLetterQueue", "orders/$DeadLetterQueue")]
    [Arguments("", "")]
    [Arguments(null, "(null)")]
    [Arguments("bestellungen-für-äpfel 😀", "bestellungen-für-äpfel 😀")]
    [Arguments("a\r\n2026-01-01 Error b", @"a\u000D\u000A2026-01-01 Error b")]
    [Arguments("a\u001b[31mb\0", @"a\u001B[31mb\u0000")]
    [Arguments("a\u2028b\u2029c\u202ed", @"a\u2028b\u2029c\u202Ed")]
    public async Task Escapes_what_could_forge_a_line_or_control_a_terminal(string? text, string expected) =>
        await Assert.That(new LogText(text).ToString()).IsEqualTo(expected);

    [Test]
    [Arguments(256, 256)]
    [Arguments(257, 256)]
    [Arguments(100_000, 256)]
    public async Task Cuts_long_text(int length, int expected) =>
        await Assert.That(new LogText(new string('a', length)).ToString()).IsEqualTo(new string('a', expected));

    // An escape has 6 characters, and a surrogate pair 2.
    [Test]
    [Arguments(250, "\n", 256)]
    [Arguments(251, "\n", 251)]
    [Arguments(254, "😀", 256)]
    [Arguments(255, "😀", 255)]
    public async Task Never_cuts_inside_an_escape_or_a_surrogate_pair(int prefix, string last, int expected) =>
        await Assert.That(new LogText(new string('a', prefix) + last + "bbb").ToString()[..Math.Min(expected, 256)].Length).IsEqualTo(expected);

    [Test]
    public async Task Half_of_a_surrogate_pair_is_replaced() =>
        await Assert.That(new LogText("a\ud83d").ToString()).IsEqualTo("a\ufffd");
}

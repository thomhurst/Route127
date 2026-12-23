using Route127.Logging;

namespace Route127.Amqp.Server.Tests;

public class LogAddressTests
{
    [Test]
    [Arguments("orders/$DeadLetterQueue", "orders/$DeadLetterQueue")]
    [Arguments("/orders", "/orders")]
    [Arguments("a@b", "a@b")]
    [Arguments("sb://localhost:5672/a@b", "sb://localhost:5672/a@b")]
    [Arguments("", "")]
    [Arguments(null, "(null)")]
    [Arguments("amqp://user:secret@localhost/orders", "amqp://localhost/orders")]
    [Arguments("amqp://user:sec@ret@localhost:5672/a@b", "amqp://localhost:5672/a@b")]
    [Arguments("amqp://secret@localhost", "amqp://localhost")]
    [Arguments("amqp://user:sec#ret@localhost/orders", "amqp://localhost/orders")]
    [Arguments("amqp://user:secret@localhost?sig=secret", "amqp://localhost")]
    [Arguments("amqp://user:secret@localhost/orders?sig=secret@x", "amqp://localhost/orders")]
    [Arguments("amqp://user:secret%3F@localhost/orders", "amqp://")]
    [Arguments("amqp://user:sec%3fret@localhost/orders?sig=secret", "amqp://")]
    [Arguments("amqp://user:sec?ret@localhost/orders", "amqp://")]
    [Arguments("amqp://user:secret@localhost?sig=secret@x", "amqp://")]
    [Arguments("sb://localhost?sig=secret@x", "sb://")]
    [Arguments("sb://localhost/orders?sig=secret&u=a://b@c", "sb://localhost/orders")]
    [Arguments("orders?sig=secret", "orders")]
    [Arguments("orders%3fsig=secret?x", "orders")]
    [Arguments("a\nb?secret", @"a\u000Ab")]
    public async Task Leaves_out_the_user_information_and_the_query(string? address, string expected) =>
        await Assert.That(new LogAddress(address).ToString()).IsEqualTo(expected);
}

using Route127.Amqp;
using Route127.Amqp.Server;
using Route127.Amqp.Tests;
using Route127.Azure.Protocol.Errors;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class ManagementErrorPropertiesTests
{
    private const string Condition = "a3 0e 61 6d 71 70 3a 6e 6f 74 2d 66 6f 75 6e 64";

    private static readonly MappedError Error = new(new AmqpErrorInfo("amqp:not-found", "None"), 404, Guid.Empty);

    [Test]
    public async Task Writes_the_status_as_an_int_and_the_condition_as_symbols()
    {
        var pairs = Write(static (ref AmqpWriter writer) => ManagementErrorProperties.Write(ref writer, Error));

        await Assert.That(pairs).IsEqualTo(
            $"statusCode=71 00 00 01 94;statusDescription=a1 04 4e 6f 6e 65;errorCondition={Condition};error-condition={Condition}");
    }

    [Test]
    public async Task Writes_only_the_condition()
    {
        var pairs = Write(static (ref AmqpWriter writer) => ManagementErrorProperties.WriteCondition(ref writer, Error.Error.Condition));

        await Assert.That(pairs).IsEqualTo($"errorCondition={Condition};error-condition={Condition}");
    }

    private delegate int WriteEntries(ref AmqpWriter writer);

    /// <summary>Writes the entries as a section with application properties, and returns its pairs.</summary>
    private static string Write(WriteEntries write) => Pairs(Section(AmqpDescriptor.ApplicationProperties, (ref AmqpWriter writer) =>
    {
        var map = writer.BeginMap();
        var count = write(ref writer);
        writer.EndMap(map, count);
    }));
}

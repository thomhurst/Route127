using Route127.Tests.Shared.Fuzzing;

namespace Route127.Amqp.ProtocolTests.HostileInput;

/// <summary>Values whose encoding is meant to exhaust the stack, the memory or the processor.</summary>
/// <remarks>
/// <c>LimitTests</c> in Route127.Amqp.Tests has the exact limits of the codec. These tests show that a client cannot reach
/// anything beyond them. They run as Native AOT too, where the stack is used differently.
/// </remarks>
public class DecodingTests
{
    // f0, a size of 5, 4,294,967,295 elements, and the constructor of null, which has no bytes for a value.
    private static readonly byte[] HugeArray = [0xf0, 0x00, 0x00, 0x00, 0x05, 0xff, 0xff, 0xff, 0xff, 0x40];

    [Test]
    [Arguments("list", 65)]
    [Arguments("map", 65)]
    [Arguments("array", 65)]
    [Arguments("list", 100_000)]
    [Arguments("map", 100_000)]
    [Arguments("array", 100_000)]
    public async Task The_codec_refuses_deep_nesting(string kind, int levels)
    {
        var value = Nested.Build(kind, levels);

        await Assert.That(() => AmqpReader.Validate(value)).ThrowsExactly<AmqpDecodeException>();
        AmqpReader.Validate(Nested.Build(kind, 64));
    }

    public static IEnumerable<Func<(string Name, byte[] Value)>> HostileValues() =>
    [
        () => ("a list with 65 levels", Nested.Build("list", 65)),
        () => ("a map with 65 levels", Nested.Build("map", 65)),
        () => ("an array with 65 levels", Nested.Build("array", 65)),

        // About as deep as the maximum frame size of 262,144 bytes allows.
        () => ("a list with 26,000 levels", Nested.Build("list", 26_000)),
        () => ("a map with 26,000 levels", Nested.Build("map", 26_000)),
        () => ("an array with 26,000 levels", Nested.Build("array", 26_000)),
        () => ("an array with 4 billion elements", HugeArray),
        () => ("a map with an odd count", [0xc1, 0x04, 0x03, 0x40, 0x40, 0x40]),
        () => ("a map that is larger than the frame", [0xd1, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x40, 0x40]),
        () => ("a map that is larger than int.MaxValue", [0xd1, 0xff, 0xff, 0xff, 0xff, 0x00, 0x00, 0x00, 0x02, 0x40, 0x40]),
    ];

    [Test]
    [MethodDataSource(nameof(HostileValues))]
    public async Task Closes_the_connection_for_a_hostile_value(string name, byte[] value)
    {
        var session = await HostileSession.StartAsync();

        // The properties of an open frame are {null: value}.
        byte[] properties = [0xd1, 0, 0, 0, 0, 0, 0, 0, 2, 0x40, .. value];
        System.Buffers.Binary.BinaryPrimitives.WriteInt32BigEndian(properties.AsSpan(1), properties.Length - 5);

        await session.Client.SendAsync(Frames.AmqpHeader, Frames.OpenWithProperties(properties));

        await session.Client.ExpectBytesAsync(Frames.AmqpHeader);
        await session.Client.ExpectAsync<Open>();
        await session.Client.ExpectCloseAsync("amqp:decode-error");
        await session.EndAsync();
    }

    // Issue #40 asks for 100 ms for one array. The time of one call depends on the machine, so this is 50 calls within 5 seconds
    // of processor time. Code that visits every element needs more than a minute for them, so the loop ends at the limit.
    [Test]
    public async Task Refuses_a_huge_array_without_visiting_its_elements()
    {
        var limit = TimeSpan.FromSeconds(5);
        var refused = 0;
        var start = ProcessorTime.OfCurrentThread;
        var used = TimeSpan.Zero;
        for (var i = 0; i < 50 && used < limit; i++)
        {
            try
            {
                AmqpReader.Validate(HugeArray);
            }
            catch (AmqpDecodeException)
            {
                refused++;
            }

            used = ProcessorTime.OfCurrentThread - start;
        }

        await Assert.That(used).IsLessThan(limit);
        await Assert.That(refused).IsEqualTo(50);
    }

    // A message can be larger than a frame, so this is the only way for a client to send 100,000 levels.
    [Test]
    [Arguments("list")]
    [Arguments("map")]
    [Arguments("array")]
    public async Task Survives_a_message_with_100_000_levels(string kind)
    {
        var session = await HostileSession.StartAsync();
        await session.Client.BeginAsync();
        await session.Client.AttachSenderAsync();
        byte[] message = [0x00, 0x53, 0x77, .. Nested.Build(kind, 100_000)];

        for (var position = 0; position < message.Length; position += 200_000)
        {
            var part = message.AsSpan(position, Math.Min(200_000, message.Length - position));
            await session.Client.SendAsync(Frames.Transfer(0, 0, "t", part, more: position + part.Length < message.Length));
        }

        // The engine does not look into a message, so the endpoint chooses the outcome.
        await Assert.That((await session.Client.ExpectAsync<Disposition>()).Settled).IsTrue();
        await session.EndAsync();
    }
}

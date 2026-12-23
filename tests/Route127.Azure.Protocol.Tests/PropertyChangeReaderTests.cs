using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

public class PropertyChangeReaderTests
{
    private static readonly string[] Names =
        ["DeadLetterReason", "DeadLetterErrorDescription", "deadletterreason", "DeadLetterReasons", "other", ""];

    [Test]
    public async Task Takes_the_same_texts_as_a_search_through_all_changes()
    {
        var random = new Random(248);
        var differences = new List<string>();
        for (var i = 0; i < 2_000; i++)
        {
            // Names repeat, and values have other types too: a string, a symbol, null and a number.
            var entries = Enumerable.Range(0, random.Next(6))
                .Select(n => (Names[random.Next(Names.Length)], (string[])[Text($"text{n}"), "a3 01 61", "40", Number(n)]))
                .Select(entry => (entry.Item1, entry.Item2[random.Next(entry.Item2.Length)]))
                .ToArray();
            var isSymbol = random.Next(2) == 0;
            var encoded = Wire.Bytes(Wire.Write((ref AmqpWriter writer) => WriteMap(ref writer, entries, isSymbol)));

            var expected = PropertyChangeReader.Read(encoded, out _) ?? [];
            var expectedReason = Take(expected, "DeadLetterReason");
            var expectedDescription = Take(expected, "DeadLetterErrorDescription");
            var changes = PropertyChangeReader.ReadDeadLetter(encoded, out var reason, out var description, out var error);

            // Null, and not an empty list, says that nothing changes.
            if (error is not null || reason != expectedReason || description != expectedDescription || changes is { Count: 0 }
                || Describe(changes ?? []) != Describe(expected))
            {
                differences.Add(Wire.Hex(encoded));
            }
        }

        await Assert.That(differences).IsEmpty();
    }

    private static string? Take(List<PropertyChange> changes, string name)
    {
        var index = changes.FindIndex(change => change.Name == name && change.Value.Kind == PropertyValueKind.String);
        if (index < 0)
        {
            return null;
        }

        var text = (string)changes[index].Value.Reference!;
        changes.RemoveAt(index);
        return text;
    }

    private static string Describe(List<PropertyChange> changes) => Join(changes.Select(change =>
        $"{change.Name}={change.Value.Kind} {change.Value.Bits} {(change.Value.Reference is byte[] bytes ? Wire.Hex(bytes) : change.Value.Reference)}"));
}

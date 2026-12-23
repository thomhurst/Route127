using Route127.Amqp;
using Route127.Amqp.Tests;
using Route127.Azure.Broker;
using static Route127.Azure.Protocol.Tests.TestMessage;

namespace Route127.Azure.Protocol.Tests;

/// <summary>Compares <see cref="MessageRewriter"/> with a slow model that keeps the properties in lists of text.</summary>
public class RandomRewriteTests
{
    private const string PartitionKey = "x-opt-partition-key";

    private static readonly string[] UserNames = ["a", "A", "b", "é", "É", "long-name", "RuleName"];

    private static readonly (string Name, int Field)[] SystemNames =
        [("MessageId", 0), ("To", 2), ("Label", 3), ("Subject", 3), ("ReplyTo", 4), ("CorrelationId", 5), ("SessionId", 10), ("ReplyToSessionId", 12)];

    [Test]
    public async Task Gives_the_same_message_as_the_model()
    {
        var random = new Random(248);
        var differences = new List<string>();
        for (var i = 0; i < 1_000; i++)
        {
            var model = Model.Create(random);
            var original = model.Encode();
            var changes = Enumerable.Range(0, random.Next(1, 8)).Select(_ => CreateChange(random)).ToArray();
            foreach (var (index, change) in changes.Index())
            {
                // Only the last change of a system property counts. An earlier one leaves no empty fields behind.
                if (!change.IsSystem || !changes[(index + 1)..].Any(later => later.IsSystem && IsSameField(later.Name, change.Name)))
                {
                    model.Apply(change);
                }
            }

            var result = Rewrite(Decode(original).Message, changes);
            if (Wire.Hex(result.Bytes.Span) != Wire.Hex(model.Encode()) || !HasNoGaps(result))
            {
                differences.Add($"{Wire.Hex(original)}: {string.Join(", ", changes)}");
            }
        }

        await Assert.That(differences).IsEmpty();
    }

    private static bool IsSameField(string first, string second) =>
        first == second || (first is "Label" or "Subject" && second is "Label" or "Subject");

    private static PropertyChange CreateChange(Random random)
    {
        var isRemoval = random.Next(4) == 0;

        // Some values are larger than the first buffer of the rewriter, and need the long form of a string.
        var text = PropertyValue.FromString(new string('x', random.Next(10) == 0 ? random.Next(200, 3_000) : random.Next(20)));
        return random.Next(5) switch
        {
            0 => new PropertyChange(SystemNames[random.Next(SystemNames.Length)].Name, IsSystem: true, isRemoval, text),
            1 => new PropertyChange("PartitionKey", IsSystem: true, isRemoval, text),
            _ => new PropertyChange(
                UserNames[random.Next(UserNames.Length)], IsSystem: false, isRemoval, random.Next(2) == 0 ? text : PropertyValue.FromInt64(random.Next())),
        };
    }

    private static string EncodeValue(PropertyValue value) => value.Kind switch
    {
        PropertyValueKind.String => Text((string)value.Reference!),
        PropertyValueKind.Int64 => Number(value.Bits),
        _ => throw new ArgumentOutOfRangeException(nameof(value)),
    };

    private sealed class Model
    {
        private readonly List<(string Key, string Value)> _annotations = [];
        private readonly List<(string Key, string Value)> _user = [];
        private string[]? _fields;

        public static Model Create(Random random)
        {
            var model = new Model();
            if (random.Next(3) > 0)
            {
                model._fields = [.. Enumerable.Range(0, 13).Select(i => IsText(i) && random.Next(2) == 0 ? Text($"f{i}") : "40")];
            }

            if (random.Next(2) == 0)
            {
                model._annotations.Add(("x-custom", "41"));
            }

            if (random.Next(2) == 0)
            {
                // The decoder refuses a key that differs from the session id.
                model._annotations.Add((PartitionKey, Text("f10")));
            }

            // MessageDecoderTests checks what the decoder does with names that differ only in case.
            foreach (var name in UserNames.Where(_ => random.Next(2) == 0).DistinctBy(name => name, StringComparer.OrdinalIgnoreCase))
            {
                model._user.Add((name, Number(random.Next())));
            }

            return model;

            static bool IsText(int field) => field is 0 or 2 or 3 or 4 or 5 or 10 or 12;
        }

        public void Apply(PropertyChange change)
        {
            if (!change.IsSystem)
            {
                ApplyUser(change);
            }
            else if (change.Name == "PartitionKey")
            {
                _annotations.RemoveAll(item => item.Key == PartitionKey);
                if (!change.IsRemoval)
                {
                    _annotations.Add((PartitionKey, EncodeValue(change.Value)));
                }
            }
            else
            {
                var field = SystemNames.Single(item => item.Name == change.Name).Field;
                _fields ??= [];
                if (field >= _fields.Length && !change.IsRemoval)
                {
                    _fields = [.. _fields, .. Enumerable.Repeat("40", field + 1 - _fields.Length)];
                }

                if (field < _fields.Length)
                {
                    _fields[field] = change.IsRemoval ? "40" : EncodeValue(change.Value);
                }
            }
        }

        public byte[] Encode() => Join(
            Map(_annotations, Annotations),
            _fields is { Length: > 0 } ? List(_fields) : [],
            Map(_user, ApplicationProperties),
            Wire.Bytes(Data),
            Wire.Bytes(Footer));

        private void ApplyUser(PropertyChange change)
        {
            if (change.IsRemoval)
            {
                _user.RemoveAll(item => IsSame(item.Key));
                return;
            }

            var index = _user.FindIndex(item => IsSame(item.Key));
            if (index < 0)
            {
                _user.Add((change.Name, EncodeValue(change.Value)));
            }
            else
            {
                _user[index] = (_user[index].Key, EncodeValue(change.Value));
            }

            bool IsSame(string key) => key.Equals(change.Name, StringComparison.OrdinalIgnoreCase);
        }

        private static byte[] Map(List<(string Key, string Value)> pairs, Func<(string Key, string Value)[], byte[]> encode) =>
            pairs.Count == 0 ? [] : encode([.. pairs]);

        private static byte[] List(string[] fields) => Section(AmqpDescriptor.Properties, (ref AmqpWriter writer) =>
        {
            var list = writer.BeginList();
            foreach (var field in fields)
            {
                writer.WriteEncoded(Wire.Bytes(field));
            }

            writer.EndList(list, fields.Length);
        });
    }
}

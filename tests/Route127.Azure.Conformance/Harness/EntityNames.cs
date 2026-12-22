using System.Security.Cryptography;

namespace Route127.Azure.Conformance.Harness;

/// <summary>Chooses the names that the queues and topics of a topology have in the broker.</summary>
internal static class EntityNames
{
    public const int MaxLength = 50;

    private const string Prefix = "r127-";
    private const int SuffixLength = 8;

    // The prefix and the hyphen before the suffix take 6 characters.
    private const int MaxTopologyNameLength = MaxLength - SuffixLength - 6;

    /// <summary>Returns the name in the broker for each local name, different on every call.</summary>
    public static IReadOnlyDictionary<string, string> Assign(Topology topology)
    {
        if (topology.Name.Length is 0 or > MaxTopologyNameLength
            || !topology.Name.All(character => char.IsAsciiLetterOrDigit(character) || character == '-'))
        {
            throw new ArgumentException(
                $"The topology name '{topology.Name}' must have 1 to {MaxTopologyNameLength} letters, digits or hyphens.",
                nameof(topology));
        }

        var names = new Dictionary<string, string>();
        foreach (var localName in topology.Queues.Select(queue => queue.Name).Concat(topology.Topics.Select(topic => topic.Name)))
        {
            var suffix = RandomNumberGenerator.GetHexString(SuffixLength, lowercase: true);
            if (!names.TryAdd(localName, $"{Prefix}{topology.Name.ToLowerInvariant()}-{suffix}"))
            {
                throw new ArgumentException($"Topology '{topology.Name}' has two entities named '{localName}'.", nameof(topology));
            }
        }

        return names;
    }
}

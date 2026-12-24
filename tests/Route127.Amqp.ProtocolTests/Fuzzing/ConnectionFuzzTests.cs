using System.Security.Cryptography;
using Route127.Tests.Shared;
using Route127.Tests.Shared.Fuzzing;

namespace Route127.Amqp.ProtocolTests.Fuzzing;

/// <summary>
/// Gives the engine whole conversations and mutations of them. The seed is fixed, so every pull request runs the same inputs.
/// </summary>
/// <remarks>Not in parallel, because the engine allocates on several threads and the test counts all of them.</remarks>
[NotInParallel]
public class ConnectionFuzzTests
{
    private const ulong Seed = 47;
    private const int Mutations = 20_000;

    private static readonly string[] Sdks = ["dotnet", "go", "java", "javascript", "python"];

    [Test]
    public async Task Frames_of_a_server()
    {
        var inputs = Corpus.Load("go-amqp/conn/");
        await Assert.That(inputs.Length).IsEqualTo(353);

        await CreateRunner(new ConnectionTarget()).RunWithSettingsAsync(inputs, Seed, Mutations);
    }

    [Test]
    public async Task Conversations_of_clients()
    {
        var target = new ConnectionTarget();
        var mutations = await CreateRunner(target).RunWithSettingsAsync(
            [.. Corpus.Load("sdk/"), .. Corpus.Load("regressions/connection/"), .. Conversations.All()], Seed, Mutations);

        // Without this, a target that refuses every input at its start would also pass.
        Console.WriteLine($"{target.Links} links, {target.Messages} messages and {target.Outcomes} outcomes.");
        await Assert.That(target.Links).IsGreaterThan(mutations / 2);
        await Assert.That(target.Messages).IsGreaterThan(mutations / 10);
        await Assert.That(target.Outcomes).IsGreaterThan(mutations / 100);
    }

    [Test]
    public async Task Every_conversation_is_valid()
    {
        var recordings = Corpus.Load("sdk/");
        await Assert.That(string.Join(' ', recordings.Select(input => input.Name.Split('/', '-')[1]).Distinct())).IsEqualTo(string.Join(' ', Sdks));

        var sdkOutcomes = 0;
        foreach (var input in recordings.Concat(Conversations.All()))
        {
            // A failure of the target does not name the input.
            Console.WriteLine($"Runs {input.Name}.");

            // The target gives up before this, so an outcome never goes out without its message.
            var target = new ConnectionTarget { TransferLimit = TestWait.Limit };
            target.Run(input.Bytes);
            await Assert.That(target.Links).IsGreaterThan(0).Because(input.Name);
            await Assert.That(target.Messages + target.Outcomes).IsGreaterThan(0).Because(input.Name);
            sdkOutcomes += input.Name.StartsWith("sdk/", StringComparison.Ordinal) ? target.Outcomes : 0;
            Console.WriteLine($"{input.Name}: {target.Links} links, {target.Messages} messages and {target.Outcomes} outcomes.");

            var parts = ConversationMutator.Split(input.Bytes);
            await Assert.That(parts.Count).IsGreaterThan(5).Because(input.Name);
            await Assert.That(parts.SelectMany(part => part).SequenceEqual(input.Bytes)).IsTrue();
        }

        // Each SDK completes the message that it receives.
        await Assert.That(sdkOutcomes).IsGreaterThanOrEqualTo(Sdks.Length);
    }

    [Test]
    public async Task A_mutation_does_not_change_the_inputs_and_has_a_limited_size()
    {
        byte[][] inputs = [[], [1, 2, 3], .. Conversations.All().Select(input => input.Bytes), new byte[Mutator.MaxLength]];
        var before = inputs.Select(Convert.ToHexString).ToArray();

        var longest = 0;
        for (var number = 0; number < 2_000; number++)
        {
            longest = Math.Max(longest, ConversationMutator.Mutate(inputs, seed: 1, number).Length);
        }

        await Assert.That(longest).IsEqualTo(Mutator.MaxLength);
        await Assert.That(inputs.Select(Convert.ToHexString).SequenceEqual(before)).IsTrue();
    }

    [Test]
    public async Task The_same_seed_gives_the_same_mutations_on_every_platform()
    {
        // Change the hash together with a mutator or Conversations. Otherwise a different hash means that the mutations depend
        // on the platform, so that a failure in CI could not be repeated elsewhere.
        byte[][] inputs = [.. Conversations.All().Select(input => input.Bytes)];
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        for (var number = 0; number < 1_000; number++)
        {
            hash.AppendData(SHA256.HashData(ConversationMutator.Mutate(inputs, Seed, number)));
        }

        await Assert.That(Convert.ToHexStringLower(hash.GetHashAndReset())).IsEqualTo("a3e63452b3d488d1110bf61f3782612b4552d1260b5a8466fdf3ae220465a473");
    }

    private static FuzzRunner CreateRunner(ConnectionTarget target) =>
        new(target.Run)
        {
            MeasuresAllThreads = true,
            Mutate = ConversationMutator.Mutate,
        };
}

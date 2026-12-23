using Route127.Tests.Shared.Fuzzing;

namespace Route127.Amqp.Tests.Fuzzing;

/// <summary>
/// Reads the go-amqp corpus, valid input and mutations of both. The seed is fixed, so every run does the same. The name of a
/// failed test says which inputs it used, and the report has the seed, the number of the mutation and the bytes.
/// </summary>
public class DecoderFuzzTests
{
    private const ulong Seed = 109;

    /// <summary>The number of mutations for each kind of input.</summary>
    private const int Mutations = 20_000;

    [Test]
    public async Task Values()
    {
        var goAmqp = Corpus.Load("go-amqp/marshal/");
        await Assert.That(goAmqp.Length).IsEqualTo(215);

        var target = new DecoderTarget();
        var mutations = await new FuzzRunner(target.Run).RunWithSettingsAsync([.. goAmqp, .. FuzzInputs.Values()], Seed, Mutations);

        // Without this, values that the library cannot write could hide that nothing is compared.
        Console.WriteLine($"{target.RepeatedValues} values were compared and {target.SkippedValues} were skipped.");
        await Assert.That(target.RepeatedValues).IsGreaterThan(mutations / 20);
        await Assert.That(target.SkippedValues).IsLessThan(target.RepeatedValues / 2);
    }

    [Test]
    public async Task Performatives_and_other_composite_types()
    {
        var target = new DecoderTarget();
        var mutations = await new FuzzRunner(target.Run).RunWithSettingsAsync([.. FuzzInputs.Composites()], Seed, Mutations);

        foreach (var (symbol, count) in target.Composites)
        {
            Console.WriteLine($"{symbol} was compared {count} times.");
        }

        // The input of each type counts once, so this needs mutations that are still valid. The rarest types have only 5 to 20
        // of them in 20,000, depending on the seed.
        foreach (var testCase in PerformativeTests.Cases().Select(create => create()))
        {
            await Assert.That(target.Composites.GetValueOrDefault(testCase.Symbol)).IsGreaterThan(mutations / 20_000).Because(testCase.Symbol);
        }
    }

    [Test]
    public async Task Messages()
    {
        var target = new DecoderTarget();
        var mutations = await new FuzzRunner(target.Run).RunWithSettingsAsync([.. FuzzInputs.Messages()], Seed, Mutations);

        Console.WriteLine($"{target.Messages} messages had valid sections.");
        await Assert.That(target.Messages).IsGreaterThan(mutations / 20);
    }
}

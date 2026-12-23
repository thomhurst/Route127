using System.Buffers.Binary;
using System.Security.Cryptography;
using Microsoft.Extensions.Time.Testing;
using Route127.Tests.Shared;
using Route127.Tests.Shared.Fuzzing;

namespace Route127.Amqp.Tests.Fuzzing;

/// <summary>Tests of the runner in <c>tests/Shared/Fuzzing</c>.</summary>
public class FuzzRunnerTests
{
    private static readonly FuzzInput Input = new("list", Wire.Bytes("c0 07 03 41 a1 01 61 54 05"));

    [Test]
    public async Task The_same_seed_gives_the_same_mutations_on_every_platform()
    {
        // Change the hash together with the mutator. A different hash without such a change means that the mutations depend
        // on the platform or the version of .NET, so that a failure in CI could not be repeated elsewhere.
        await Assert.That(HashMutations(seed: 109)).IsEqualTo("6d978b88af1a79d50547d64bae0efcd4089d201d4e79b98f90fa1992eded271b");
        await Assert.That(HashMutations(seed: 110)).IsNotEqualTo(HashMutations(seed: 109));
    }

    [Test]
    public async Task A_mutation_does_not_change_the_inputs_and_has_a_limited_size()
    {
        byte[][] inputs = [Input.Bytes, [], new byte[Mutator.MaxLength]];
        var before = inputs.Select(Convert.ToHexString).ToArray();

        var longest = 0;
        for (var number = 0; number < 2_000; number++)
        {
            longest = Math.Max(longest, Mutator.Mutate(inputs, seed: 1, number).Length);
        }

        await Assert.That(longest).IsEqualTo(Mutator.MaxLength);
        await Assert.That(inputs.Select(Convert.ToHexString).SequenceEqual(before)).IsTrue();
    }

    [Test]
    public async Task Runs_every_input_and_then_the_mutations()
    {
        var inputs = new List<string>();
        await new FuzzRunner(bytes => inputs.Add(Convert.ToHexString(bytes))).RunAsync([Input, new("null", [0x40])], seed: 5, mutations: 3);

        byte[][] bytes = [Input.Bytes, [0x40]];
        string[] expected =
        [
            Convert.ToHexString(Input.Bytes),
            "40",
            Convert.ToHexString(Mutator.Mutate(bytes, 5, 0)),
            Convert.ToHexString(Mutator.Mutate(bytes, 5, 1)),
            Convert.ToHexString(Mutator.Mutate(bytes, 5, 2)),
        ];
        await Assert.That(string.Join('\n', inputs)).IsEqualTo(string.Join('\n', expected));
    }

    [Test]
    public async Task Another_exception_fails_the_run_with_the_seed_and_the_input()
    {
        var calls = 0;
        byte[] failed = [];
        var runner = new FuzzRunner(bytes =>
        {
            // The input itself is the first call, so this is the mutation with the number 6.
            if (++calls == 8)
            {
                failed = bytes;
                throw new IndexOutOfRangeException("Broken on purpose.");
            }
        });

        var exception = await Assert.That(() => runner.RunAsync([Input], seed: 127, mutations: 100)).Throws<FuzzFailureException>();

        await Assert.That(calls).IsEqualTo(8);
        await Assert.That(exception!.Message).IsEqualTo(
            "Mutation 6 with seed 127 gave IndexOutOfRangeException: Broken on purpose.\n"
            + $"Input ({failed.Length} bytes): {Convert.ToHexStringLower(failed)}");
        await Assert.That(exception.InnerException).IsTypeOf<IndexOutOfRangeException>();

        // What the report says is enough to get the input again.
        await Assert.That(Mutator.Mutate([Input.Bytes], 127, 6).SequenceEqual(failed)).IsTrue();
    }

    [Test]
    public async Task A_failure_of_an_input_names_it()
    {
        var runner = new FuzzRunner(static _ => throw new InvalidOperationException("Broken on purpose."));

        await Assert.That(() => runner.RunAsync([Input], seed: 1, mutations: 0)).Throws<FuzzFailureException>()
            .WithMessage("Input 'list' with seed 1 gave InvalidOperationException: Broken on purpose.\nInput (9 bytes): c0070341a101615405");
    }

    [Test]
    public async Task A_failure_saves_the_input()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"route127-fuzz-{Guid.NewGuid():N}");
        try
        {
            var runner = new FuzzRunner(static _ => throw new InvalidOperationException("Broken on purpose.")) { FailureDirectory = directory };

            var exception = await Assert.That(() => runner.RunAsync([Input], seed: 1, mutations: 0)).Throws<FuzzFailureException>();

            var file = Directory.GetFiles(directory).Single();
            await Assert.That(exception!.Message).EndsWith($"\nSaved as {file}");
            await Assert.That((await File.ReadAllBytesAsync(file)).SequenceEqual(Input.Bytes)).IsTrue();
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    [Test]
    public async Task Runs_mutations_until_the_time_is_over()
    {
        // Every call takes one second. The input itself is the first.
        var clock = new ManualClock();
        var runner = new FuzzRunner(_ => clock.Seconds++) { Clock = clock };

        await Assert.That(await runner.RunAsync([Input], seed: 1, TimeSpan.FromSeconds(5))).IsEqualTo(4);
        await Assert.That(clock.Seconds).IsEqualTo(5);
    }

    [Test]
    public async Task Another_mutator_can_be_used()
    {
        var inputs = new List<string>();
        var runner = new FuzzRunner(bytes => inputs.Add(Convert.ToHexString(bytes))) { Mutate = static (_, seed, number) => [(byte)seed, (byte)number] };

        await runner.RunAsync([Input], seed: 5, mutations: 2);

        await Assert.That(string.Join(' ', inputs)).IsEqualTo($"{Convert.ToHexString(Input.Bytes)} 0500 0501");
    }

    [Test]
    public async Task Memory_of_another_thread_counts_when_all_threads_are_measured()
    {
        static void AllocateElsewhere(byte[] input)
        {
            var thread = new Thread(static () => GC.KeepAlive(new byte[20_000_000]));
            thread.Start();
            thread.Join();
        }

        // Other tests run at the same time, so the number of bytes is not exact.
        await new FuzzRunner(AllocateElsewhere).RunAsync([Input], seed: 1, mutations: 0);
        await Assert.That(() => new FuzzRunner(AllocateElsewhere) { MeasuresAllThreads = true }.RunAsync([Input], seed: 1, mutations: 0))
            .Throws<FuzzFailureException>()
            .WithMessageMatching("Input 'list' with seed 1 allocated *");
    }

    [Test]
    public async Task Too_much_memory_fails_the_run()
    {
        var runner = new FuzzRunner(static _ => GC.KeepAlive(new byte[2_000_000])) { AllocationLimit = 1_000_000 };

        await Assert.That(() => runner.RunAsync([Input], seed: 1, mutations: 0)).Throws<FuzzFailureException>()
            .WithMessageMatching("Input 'list' with seed 1 allocated 2*");
    }

    [Test]
    public async Task Too_much_time_fails_the_run_when_it_happens_again()
    {
        var calls = 0;
        var runner = new FuzzRunner(_ => calls++) { TimeLimit = TimeSpan.FromTicks(-1) };

        await Assert.That(() => runner.RunAsync([Input], seed: 1, mutations: 0)).Throws<FuzzFailureException>()
            .WithMessageMatching("Input 'list' with seed 1 took *");
        await Assert.That(calls).IsEqualTo(2);
    }

    [Test]
    public async Task Work_fails_the_run_when_it_takes_too_much_processor_time()
    {
        var runner = new FuzzRunner(static _ =>
        {
            var start = ProcessorTime.OfCurrentThread;
            while (ProcessorTime.OfCurrentThread - start < TimeSpan.FromMilliseconds(20))
            {
                Thread.SpinWait(100);
            }
        })
        {
            TimeLimit = TimeSpan.FromMilliseconds(10),
        };

        await Assert.That(() => runner.RunAsync([Input], seed: 1, mutations: 0)).Throws<FuzzFailureException>()
            .WithMessageMatching("Input 'list' with seed 1 took * seconds of processor time*");
    }

    [Test]
    public async Task Time_without_a_processor_does_not_count()
    {
        // A sleep stands for a busy machine that does not run the thread. A longer pause than this one changes nothing.
        var runner = new FuzzRunner(static _ => Thread.Sleep(300)) { TimeLimit = TimeSpan.FromMilliseconds(200) };

        await Assert.That(await runner.RunAsync([Input], seed: 1, mutations: 0)).IsEqualTo(0);
    }

    [Test]
    public async Task An_input_that_never_ends_fails_the_run()
    {
        using var target = new HangingTarget();

        await Assert.That(await target.FailAsync([Input], mutations: 0)).StartsWith(
            $"Input 'list' with seed 1 had not ended after {50:F1} seconds, when the {50:F1} seconds of the run were over\n");
    }

    [Test]
    public async Task A_run_that_failed_does_not_go_on_with_the_next_input()
    {
        using var target = new HangingTarget();
        await target.FailAsync([Input, new("null", [0x40])], mutations: 10);

        await Assert.That(target.EndInput()).IsEqualTo(1);
    }

    private static string HashMutations(ulong seed)
    {
        using var hash = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        byte[][] inputs = [.. FuzzInputs.Composites().Select(input => input.Bytes)];
        var length = new byte[4];
        for (var number = 0; number < 1_000; number++)
        {
            var bytes = Mutator.Mutate(inputs, seed, number);
            BinaryPrimitives.WriteInt32BigEndian(length, bytes.Length);
            hash.AppendData(length);
            hash.AppendData(bytes);
        }

        return Convert.ToHexStringLower(hash.GetHashAndReset());
    }

    /// <summary>A target that hangs in its first input. The limit of the run is over only after that input has started.</summary>
    private sealed class HangingTarget : IDisposable
    {
        private readonly TaskCompletionSource<Thread> _started = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ManualResetEventSlim _release = new();
        private int _calls;

        /// <summary>Runs the inputs until the limit, and returns the message of the failure.</summary>
        public async Task<string> FailAsync(FuzzInput[] inputs, int mutations)
        {
            var clock = new FakeTimeProvider();
            var limit = TimeSpan.FromSeconds(50);
            var run = new FuzzRunner(Hang) { RunLimit = limit, Clock = clock }.RunAsync(inputs, seed: 1, mutations);

            // The run already waits with the clock when it returns its task.
            await _started.Task.WaitAsync(TestWait.Limit);
            clock.Advance(limit);

            var exception = await Assert.That(async () => await run.WaitAsync(TestWait.Limit)).ThrowsExactly<FuzzFailureException>();
            return exception!.Message;
        }

        /// <summary>Lets the input end, waits for the end of the thread, and returns the number of inputs that ran.</summary>
        public int EndInput()
        {
            _release.Set();
            _started.Task.Result.Join();
            return _calls;
        }

        // The event is not disposed, because the thread can still use it.
        public void Dispose() => _release.Set();

        private void Hang(byte[] input)
        {
            _calls++;
            _started.TrySetResult(Thread.CurrentThread);
            _release.Wait();
        }
    }

    private sealed class ManualClock : TimeProvider
    {
        public long Seconds { get; set; }

        public override long TimestampFrequency => 1;

        public override long GetTimestamp() => Seconds;
    }
}

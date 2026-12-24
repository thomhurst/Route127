using System.Security.Cryptography;

namespace Route127.Tests.Shared.Fuzzing;

/// <summary>Gives a target many inputs, and checks the time and memory that each one takes.</summary>
/// <param name="target">
/// Reads one input. It returns when it accepts or refuses the input as it should, and throws for a defect.
/// </param>
/// <remarks>
/// A stack overflow ends the process before the runner can report the input. The runtime prints the stack, and the run with the
/// same seed ends at the same input again.
/// </remarks>
internal sealed class FuzzRunner(Action<byte[]> target)
{
    /// <summary>
    /// The processor time that one input can take. Real time also grows when other work keeps the machine busy, so an input that
    /// is not slow could fail. An input that waits instead of working has only <see cref="RunLimit"/>.
    /// </summary>
    public TimeSpan TimeLimit { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The real time that the whole run can take, or null for almost all that the test has left. The run then fails with the input
    /// that it is at, without waiting for it. A shorter limit for each input could end one that is only slow on a busy machine.
    /// </summary>
    public TimeSpan? RunLimit { get; init; }

    /// <summary>The bytes that one input can allocate.</summary>
    public long AllocationLimit { get; init; } = 16 * 1024 * 1024;

    /// <summary>
    /// Whether to count the allocations and the processor time of all threads, for a target whose work continues on others. No
    /// other test can run at the same time then. Otherwise only the thread of the target counts.
    /// </summary>
    public bool MeasuresAllThreads { get; init; }

    /// <summary>Gives the mutation with a number. It must depend only on its arguments.</summary>
    public Func<IReadOnlyList<byte[]>, ulong, int, byte[]> Mutate { get; init; } = Mutator.Mutate;

    /// <summary>Measures the length of a run and <see cref="RunLimit"/>. The processor time of an input does not use it.</summary>
    public TimeProvider Clock { get; init; } = TimeProvider.System;

    /// <summary>Where to save the bytes of an input that failed, or null to only report them.</summary>
    public string? FailureDirectory { get; set; }

    /// <summary>Runs every input once as it is, and then the mutations with the numbers from zero.</summary>
    /// <returns>The number of mutations that ran.</returns>
    /// <exception cref="FuzzFailureException">An input failed. The rest did not run.</exception>
    public Task<int> RunAsync(IReadOnlyList<FuzzInput> inputs, ulong seed, int mutations) =>
        RunAsync(inputs, seed, number => number < mutations);

    /// <summary>Runs every input once as it is, and then mutations until the time is over.</summary>
    /// <returns>The number of mutations that ran.</returns>
    /// <exception cref="FuzzFailureException">An input failed. The rest did not run.</exception>
    public Task<int> RunAsync(IReadOnlyList<FuzzInput> inputs, ulong seed, TimeSpan duration)
    {
        var start = Clock.GetTimestamp();
        return RunAsync(inputs, seed, _ => Clock.GetElapsedTime(start) < duration);
    }

    private async Task<int> RunAsync(IReadOnlyList<FuzzInput> inputs, ulong seed, Func<int, bool> hasMutation)
    {
        try
        {
            return await RunCasesAsync(inputs, seed, hasMutation);
        }
        catch (FuzzFailureException exception) when (FailureDirectory is not null)
        {
            Directory.CreateDirectory(FailureDirectory);
            var path = Path.Combine(FailureDirectory, $"{Convert.ToHexStringLower(SHA256.HashData(exception.Input))[..16]}.bin");
            await File.WriteAllBytesAsync(path, exception.Input);
            throw new FuzzFailureException($"{exception.Message}\nSaved as {path}", exception.Input, exception.InnerException);
        }
    }

    private async Task<int> RunCasesAsync(IReadOnlyList<FuzzInput> inputs, ulong seed, Func<int, bool> hasMutation)
    {
        var mutations = 0;
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Case? current = null;
        var isAbandoned = false;

        // A thread of its own can be left behind when an input hangs, and its allocations are only those of the target.
        var thread = new Thread(() =>
        {
            try
            {
                foreach (var input in inputs)
                {
                    if (Volatile.Read(ref isAbandoned))
                    {
                        return;
                    }

                    Run(new Case($"Input '{input.Name}'", seed, input.Bytes, Clock));
                }

                byte[][] bytes = [.. inputs.Select(input => input.Bytes)];
                for (; !Volatile.Read(ref isAbandoned) && hasMutation(mutations); mutations++)
                {
                    Run(new Case($"Mutation {mutations}", seed, Mutate(bytes, seed, mutations), Clock));
                }

                completion.SetResult();
            }
            catch (Exception exception)
            {
                completion.SetException(exception);
            }

            void Run(Case next)
            {
                Volatile.Write(ref current, next);
                RunOne(next);
            }
        })
        {
            IsBackground = true,
            Name = "Fuzz target",
        };
        var limit = RunLimit ?? TestWait.Limit;
        thread.Start();

        while (true)
        {
            try
            {
                await completion.Task.WaitAsync(limit, Clock);
                return mutations;
            }
            catch (TimeoutException)
            {
                // The run can also have ended just now, or not have started. Then the next wait decides.
                if (!completion.Task.IsCompleted && Volatile.Read(ref current) is { } last)
                {
                    // Otherwise a run that is only slow would go on, and its work would count for later tests.
                    Volatile.Write(ref isAbandoned, true);
                    throw last.Fail(
                        $"had not ended after {last.Elapsed.TotalSeconds:F1} seconds, when the {limit.TotalSeconds:F1} seconds of the run were over");
                }
            }
        }
    }

    private void RunOne(Case next)
    {
        var (elapsed, allocated) = Measure(next);
        if (elapsed > TimeLimit)
        {
            // The first call can include the compilation of the target. An input that is really slow is slow again.
            (elapsed, _) = Measure(next);
            if (elapsed > TimeLimit)
            {
                throw next.Fail($"took {elapsed.TotalSeconds:F1} seconds of processor time");
            }
        }

        if (allocated > AllocationLimit)
        {
            throw next.Fail($"allocated {allocated} bytes");
        }
    }

    private (TimeSpan Elapsed, long Allocated) Measure(Case next)
    {
        var allocated = GetAllocatedBytes();
        var start = GetProcessorTime();
        try
        {
            target(next.Bytes);
        }
        catch (Exception exception)
        {
            throw next.Fail($"gave {exception.GetType().Name}: {exception.Message}", exception);
        }

        return (GetProcessorTime() - start, GetAllocatedBytes() - allocated);
    }

    // The total is a few kilobytes per thread behind without a precise count. That does not matter for a limit of megabytes.
    private long GetAllocatedBytes() =>
        MeasuresAllThreads ? GC.GetTotalAllocatedBytes() : GC.GetAllocatedBytesForCurrentThread();

    private TimeSpan GetProcessorTime() => MeasuresAllThreads ? ProcessorTime.OfProcess : ProcessorTime.OfCurrentThread;

    private sealed class Case(string name, ulong seed, byte[] bytes, TimeProvider clock)
    {
        private readonly long _start = clock.GetTimestamp();

        public byte[] Bytes => bytes;

        /// <summary>The real time since the input started.</summary>
        public TimeSpan Elapsed => clock.GetElapsedTime(_start);

        public FuzzFailureException Fail(string problem, Exception? cause = null) =>
            new($"{name} with seed {seed} {problem}\nInput ({bytes.Length} bytes): {Convert.ToHexStringLower(bytes)}", bytes, cause);
    }
}

/// <summary>An input that the runner uses as it is and as the start of mutations.</summary>
internal sealed record FuzzInput(string Name, byte[] Bytes);

/// <summary>Reports the input that failed, and how to get it again.</summary>
internal sealed class FuzzFailureException(string message, byte[] input, Exception? cause) : Exception(message, cause)
{
    public byte[] Input { get; } = input;
}

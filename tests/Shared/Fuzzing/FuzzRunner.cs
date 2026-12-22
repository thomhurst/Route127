using System.Diagnostics;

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
    /// <summary>The time that one input can take.</summary>
    public TimeSpan TimeLimit { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>After this time, an input counts as one that never ends. The run then stops without waiting for it.</summary>
    public TimeSpan HangTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>The bytes that one input can allocate on the thread of the target.</summary>
    public long AllocationLimit { get; init; } = 16 * 1024 * 1024;

    /// <summary>Runs every input once as it is, and then the mutations with the numbers from zero.</summary>
    /// <exception cref="FuzzFailureException">An input failed. The rest did not run.</exception>
    public async Task RunAsync(IReadOnlyList<FuzzInput> inputs, ulong seed, int mutations)
    {
        var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Case? current = null;

        // A thread of its own can be left behind when an input hangs, and its allocations are only those of the target.
        var thread = new Thread(() =>
        {
            try
            {
                foreach (var next in GetCases(inputs, seed, mutations))
                {
                    Volatile.Write(ref current, next);
                    RunOne(next);
                }

                completion.SetResult();
            }
            catch (Exception exception)
            {
                completion.SetException(exception);
            }
        })
        {
            IsBackground = true,
            Name = "Fuzz target",
        };
        thread.Start();

        while (true)
        {
            var before = Volatile.Read(ref current);
            try
            {
                await completion.Task.WaitAsync(HangTimeout);
                return;
            }
            catch (TimeoutException)
            {
                // The run can also have ended just now, or be busy with a later input. Then the next wait decides.
                if (!completion.Task.IsCompleted && before is not null && ReferenceEquals(before, Volatile.Read(ref current)))
                {
                    throw before.Fail($"did not end within {HangTimeout.TotalSeconds} seconds");
                }
            }
        }
    }

    private static IEnumerable<Case> GetCases(IReadOnlyList<FuzzInput> inputs, ulong seed, int mutations)
    {
        foreach (var input in inputs)
        {
            yield return new Case($"Input '{input.Name}'", seed, input.Bytes);
        }

        byte[][] bytes = [.. inputs.Select(input => input.Bytes)];
        for (var number = 0; number < mutations; number++)
        {
            yield return new Case($"Mutation {number}", seed, Mutator.Mutate(bytes, seed, number));
        }
    }

    private void RunOne(Case next)
    {
        var (elapsed, allocated) = Measure(next);
        if (elapsed > TimeLimit)
        {
            // The machine can pause a thread for a while. An input that is really slow is slow again.
            (elapsed, _) = Measure(next);
            if (elapsed > TimeLimit)
            {
                throw next.Fail($"took {elapsed.TotalSeconds:F1} seconds");
            }
        }

        if (allocated > AllocationLimit)
        {
            throw next.Fail($"allocated {allocated} bytes");
        }
    }

    private (TimeSpan Elapsed, long Allocated) Measure(Case next)
    {
        var allocated = GC.GetAllocatedBytesForCurrentThread();
        var start = Stopwatch.GetTimestamp();
        try
        {
            target(next.Bytes);
        }
        catch (Exception exception)
        {
            throw next.Fail($"gave {exception.GetType().Name}: {exception.Message}", exception);
        }

        return (Stopwatch.GetElapsedTime(start), GC.GetAllocatedBytesForCurrentThread() - allocated);
    }

    private sealed record Case(string Name, ulong Seed, byte[] Bytes)
    {
        public FuzzFailureException Fail(string problem, Exception? cause = null) =>
            new($"{Name} with seed {Seed} {problem}\nInput ({Bytes.Length} bytes): {Convert.ToHexStringLower(Bytes)}", cause);
    }
}

/// <summary>An input that the runner uses as it is and as the start of mutations.</summary>
internal sealed record FuzzInput(string Name, byte[] Bytes);

/// <summary>Reports the input that failed, and how to get it again.</summary>
internal sealed class FuzzFailureException(string message, Exception? cause) : Exception(message, cause);

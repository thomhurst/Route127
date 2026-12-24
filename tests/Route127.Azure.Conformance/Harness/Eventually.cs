using System.Collections;
using System.Runtime.CompilerServices;
using Route127.Tests.Shared;

namespace Route127.Azure.Conformance.Harness;

/// <summary>Waits for something that the broker does in its own time. Use it instead of a fixed delay.</summary>
public static class Eventually
{
    private static readonly TimeSpan PollInterval = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// Observes a value until it meets a condition, and returns it. Fails with the last value when the deadline passes. An
    /// exception from <paramref name="observe"/> ends the wait, because it shows a defect and not a value.
    /// </summary>
    /// <param name="observe">Reads the value. Its token is cancelled at the deadline.</param>
    /// <param name="condition">Whether the value is the expected one.</param>
    /// <param name="cancellationToken">The token of the test.</param>
    /// <param name="deadline">How long to wait. By default <see cref="TestWait.Limit"/>, which only ends a test that hangs.</param>
    /// <param name="conditionText">Filled in by the compiler.</param>
    public static async Task<T> AssertAsync<T>(
        Func<CancellationToken, Task<T>> observe,
        Func<T, bool> condition,
        CancellationToken cancellationToken,
        TimeSpan? deadline = null,
        [CallerArgumentExpression(nameof(condition))] string conditionText = "")
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var time = deadline ?? TestWait.Limit;
        limit.CancelAfter(time);

        var last = "nothing, because the first observation did not finish";
        try
        {
            while (true)
            {
                var value = await observe(limit.Token);
                if (condition(value))
                {
                    return value;
                }

                last = Describe(value);
                await Task.Delay(PollInterval, limit.Token);
            }
        }
        catch (OperationCanceledException) when (limit.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"The condition `{conditionText}` did not hold within {time}. The last observed value was {last}.");
        }
    }

    /// <summary>Waits for a task that something else completes, such as a signal of a handler. The failure names it.</summary>
    /// <param name="task">The task.</param>
    /// <param name="cancellationToken">The token of the test.</param>
    /// <param name="deadline">How long to wait. By default <see cref="TestWait.Limit"/>, which only ends a test that hangs.</param>
    /// <param name="taskText">Filled in by the compiler.</param>
    public static async Task CompletesAsync(
        Task task,
        CancellationToken cancellationToken,
        TimeSpan? deadline = null,
        [CallerArgumentExpression(nameof(task))] string taskText = "")
    {
        var time = deadline ?? TestWait.Limit;
        try
        {
            await task.WaitAsync(time, cancellationToken);
        }
        catch (TimeoutException) when (!task.IsCompleted)
        {
            throw new TimeoutException($"`{taskText}` did not complete within {time}.");
        }
    }

    private static string Describe(object? value) => value switch
    {
        null => "null",
        string text => $"\"{text}\"",
        IEnumerable items => $"[{string.Join(", ", items.Cast<object?>().Select(Describe))}]",
        _ => value.ToString() ?? "null",
    };
}

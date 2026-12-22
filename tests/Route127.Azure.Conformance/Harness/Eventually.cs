using System.Collections;
using System.Runtime.CompilerServices;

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
    /// <param name="deadline">How long to wait. Choose it generously, because a passing test does not wait for it.</param>
    /// <param name="cancellationToken">The token of the test.</param>
    /// <param name="conditionText">Filled in by the compiler.</param>
    public static async Task<T> AssertAsync<T>(
        Func<CancellationToken, Task<T>> observe,
        Func<T, bool> condition,
        TimeSpan deadline,
        CancellationToken cancellationToken = default,
        [CallerArgumentExpression(nameof(condition))] string conditionText = "")
    {
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        limit.CancelAfter(deadline);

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
            throw new TimeoutException($"The condition `{conditionText}` did not hold within {deadline}. The last observed value was {last}.");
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

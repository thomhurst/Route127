using System.Collections.Concurrent;
using Azure.Messaging.ServiceBus;

namespace Route127.Azure.Conformance.Recovery;

/// <summary>
/// Collects the errors of a processor. A processor also reports the exceptions of its handlers here, so a failed assertion in
/// a handler ends the test at once through <see cref="WaitAsync"/>.
/// </summary>
/// <param name="isExpected">Chooses the errors that the test allows. By default there are none.</param>
internal sealed class ProcessorErrors(Func<Exception, bool>? isExpected = null)
{
    private static readonly TimeSpan Deadline = TimeSpan.FromSeconds(90);

    private readonly TaskCompletionSource _unexpected = new(TaskCreationOptions.RunContinuationsAsynchronously);

    /// <summary>Every error, also those that the test allows.</summary>
    public ConcurrentQueue<Exception> All { get; } = [];

    public Task OnErrorAsync(ProcessErrorEventArgs args)
    {
        All.Enqueue(args.Exception);
        if (isExpected?.Invoke(args.Exception) != true)
        {
            _unexpected.TrySetException(new InvalidOperationException($"The processor reported an error from {args.ErrorSource}.", args.Exception));
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Waits for the result of a handler. Throws the first unexpected error instead when that comes first. The deadline is far
    /// away, because a passing test does not wait for it.
    /// </summary>
    public async Task WaitAsync(Task result, CancellationToken cancellationToken)
    {
        try
        {
            await await Task.WhenAny(result, _unexpected.Task).WaitAsync(Deadline, cancellationToken);
        }
        catch (TimeoutException) when (!result.IsCompleted && !_unexpected.Task.IsCompleted)
        {
            throw new TimeoutException(
                $"The handlers did not finish within {Deadline}. The processor reported {All.Count} errors, the last ones: {string.Join("\n", All.TakeLast(5))}");
        }
    }

    /// <summary>Throws the first unexpected error, if there was one.</summary>
    public Task AssertNoneAsync() => _unexpected.Task.IsCompleted ? _unexpected.Task : Task.CompletedTask;
}

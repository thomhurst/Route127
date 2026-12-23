namespace Route127.Amqp.Server.Tests;

public class AsyncSignalTests
{
    [Test]
    public async Task Wait_goes_on_when_the_thread_pool_has_no_memory_and_the_next_signal_ends_it()
    {
        var hasMemory = false;
        var queued = new List<IThreadPoolWorkItem>();
        var signal = new AsyncSignal(item =>
        {
            if (hasMemory)
            {
                queued.Add(item);
            }

            return hasMemory;
        });
        var wait = signal.WaitAsync().AsTask();

        await Assert.That(signal.Set()).IsFalse();
        await Assert.That(signal.Set()).IsFalse();
        await Assert.That(wait.IsCompleted).IsFalse();

        hasMemory = true;
        await Assert.That(signal.Set()).IsTrue();
        queued.Single().Execute();
        await wait;

        // Nothing is left of the signals that failed.
        var next = signal.WaitAsync().AsTask();
        await Assert.That(next.IsCompleted).IsFalse();
        signal.SetAndRun();
        await next;
    }

    [Test]
    public async Task Signal_that_comes_while_the_queue_fails_does_not_end_the_wait_of_nobody()
    {
        AsyncSignal signal = null!;
        var calls = 0;
        signal = new AsyncSignal(_ =>
        {
            if (++calls == 1)
            {
                // As from another thread at this moment.
                signal.Set();
            }

            return false;
        });
        var wait = signal.WaitAsync().AsTask();

        signal.Set();
        signal.SetAndRun();

        await wait;
        await Assert.That(calls).IsEqualTo(1);
    }

    [Test]
    public async Task Signals_before_a_wait_merge_into_one()
    {
        var signal = new AsyncSignal();
        signal.Set();
        signal.Set();

        await signal.WaitAsync();

        var next = signal.WaitAsync().AsTask();
        await Assert.That(next.IsCompleted).IsFalse();
        signal.Set();
        await next;
    }
}

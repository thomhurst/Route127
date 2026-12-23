using System.IO.Pipelines;
using Route127.Bench.Common;

namespace Route127.Bench.Tests;

/// <summary>A timeout says which step was slow. The steps are chosen here, so the speed of the machine does not matter.</summary>
public class AmqpHeaderTests
{
    private static readonly TimeSpan Limit = TimeSpan.FromMilliseconds(1);

    [Test]
    public async Task A_timeout_while_connecting_says_so()
    {
        var exception = await Assert.That(() => AmqpHeader.IsAnsweredAsync(
            "server:5672",
            async token =>
            {
                await Task.Delay(Timeout.Infinite, token);
                return Stream.Null;
            },
            Limit,
            CancellationToken.None)).Throws<TimeoutException>();

        await Assert.That(exception!.Message).StartsWith("server:5672 did not accept or refuse the connection within");
    }

    [Test]
    public async Task A_timeout_while_waiting_for_the_answer_says_so()
    {
        var exception = await Assert.That(() => AmqpHeader.IsAnsweredAsync(
            "server:5672", _ => Task.FromResult<Stream>(new SilentStream()), Limit, CancellationToken.None)).Throws<TimeoutException>();

        await Assert.That(exception!.Message).StartsWith("server:5672 accepted the connection, but did not answer the AMQP protocol header within");
    }

    [Test]
    public async Task Cancellation_by_the_caller_is_not_a_timeout()
    {
        await Assert.That(() => AmqpHeader.IsAnsweredAsync(
            "server:5672", _ => Task.FromResult<Stream>(new SilentStream()), TimeSpan.FromMinutes(1), new CancellationToken(canceled: true)))
            .Throws<OperationCanceledException>();
    }

    /// <summary>Takes what is written to it, and never has anything to read.</summary>
    private sealed class SilentStream : MemoryStream
    {
        private readonly Pipe _nothing = new();

        public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            await _nothing.Reader.ReadAsync(cancellationToken);
            return 0;
        }
    }
}

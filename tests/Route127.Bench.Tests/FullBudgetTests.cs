using Route127.Azure;
using Route127.Bench.Footprint;

namespace Route127.Bench.Tests;

public class FullBudgetTests
{
    [Test]
    [Arguments(nameof(FullBudgetLoad.Tiny))]
    [Arguments(nameof(FullBudgetLoad.Small))]
    [Arguments(nameof(FullBudgetLoad.Large))]
    [Arguments(nameof(FullBudgetLoad.Mixed))]
    [Arguments(nameof(FullBudgetLoad.Topic))]
    public async Task Clients_send_and_receive_after_the_budget_was_full(string load, CancellationToken ct)
    {
        var subscriptions = string.Join(',', Enumerable.Range(0, 10).Select(index => $$"""{ "Name": "sub-{{index}}" }"""));
        await using var server = await EmulatorServer.StartAsync(new EmulatorServerOptions
        {
            MemoryBudgetInBytes = 4 * 1024 * 1024,
            // The clients do not retry, so a connection that the server closes on a busy machine would end the test.
            ProtocolDetectionLimit = TimeSpan.FromMinutes(5),
            ConfigJson = $$"""
                { "UserConfig": { "Namespaces": [ { "Name": "sbemulatorns", "Queues": [ { "Name": "bench-queue" } ],
                  "Topics": [ { "Name": "bench-topic", "Subscriptions": [ {{subscriptions}} ] } ] } ] } }
                """,
        });
        var probe = new FullBudgetProbe(Enum.Parse<FullBudgetLoad>(load));

        await probe.LoadAsync(AmqpCheck.ConnectionString("127.0.0.1", server.AmqpPort), WaitForMoreAsync, ct);

        await Assert.That(probe.Received).IsPositive();
        await Assert.That(probe.Refusals).IsGreaterThan(1);

        // Not a time, because a slow machine needs longer. The second refusal shows that the budget is still full.
        async Task WaitForMoreAsync(CancellationToken stop)
        {
            while (probe.Received == 0 || probe.Refusals < 2)
            {
                await Task.Delay(10, stop);
            }
        }
    }

    [Test]
    public async Task A_failure_keeps_the_errors_and_not_the_rest_of_the_log()
    {
        var failure = FullBudgetRun.Shorten("""
            docker run failed with exit code 134: Unhandled exception.
               at Some.Method()
            The server container is running, exit code 0. Its last output was:
            2026-12-23T13:42:30.205Z Information Route127.Azure.Broker.Broker: Created Queue bench-queue.
            2026-12-23T13:42:41.643Z Error Route127.Amqp.Server.AmqpConnectionHost: Exception="System.OutOfMemoryException"
            """);

        await Assert.That(failure).IsEqualTo(
            "docker run failed with exit code 134: Unhandled exception. The server container is running, exit code 0. Its last output was: "
            + "2026-12-23T13:42:41.643Z Error Route127.Amqp.Server.AmqpConnectionHost: Exception=\"System.OutOfMemoryException\"");
    }
}

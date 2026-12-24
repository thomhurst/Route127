using System.Runtime.CompilerServices;
using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;
using Route127.Tests.Shared;

namespace Route127.Azure.Conformance.Recovery;

/// <summary>Steps that the tests of processors and faults share.</summary>
internal static class RecoveryExtensions
{
    /// <summary>
    /// Options for a client that is expected to lose its connection. The default delay between tries is 0.8 seconds, and grows.
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Primitives/ServiceBusRetryOptions.cs#L16-L31
    /// </summary>
    public static ServiceBusClientOptions FastRetries => new()
    {
        RetryOptions = new ServiceBusRetryOptions
        {
            TryTimeout = TimeSpan.FromSeconds(10), MaxRetries = 5, Delay = TimeSpan.FromMilliseconds(50), MaxDelay = TimeSpan.FromSeconds(1),
        },
    };

    /// <summary>
    /// The limit of a wait that a handler can do. It ends before the wait of the test for its handlers, because its failure says more.
    /// </summary>
    private static TimeSpan HandlerLimit => TestWait.GetLimitBefore(TimeSpan.FromSeconds(10));

    /// <summary>Waits until something that this process can see has happened. Also for handlers.</summary>
    public static Task UntilAsync(
        Func<bool> condition, CancellationToken cancellationToken, [CallerArgumentExpression(nameof(condition))] string conditionText = "") =>
        Eventually.AssertAsync(_ => Task.FromResult(condition()), isTrue => isTrue, cancellationToken, HandlerLimit, conditionText);

    /// <summary>Waits in a handler for a signal from another one.</summary>
    public static Task UntilSignalledAsync(
        Task signal, CancellationToken cancellationToken, [CallerArgumentExpression(nameof(signal))] string signalText = "") =>
        Eventually.CompletesAsync(signal, cancellationToken, HandlerLimit, signalText);

    /// <summary>Waits until a lock that nobody renews has ended, also when the clock of the server is a little behind.</summary>
    public static Task UntilExpiredAsync(DateTimeOffset lockedUntil, CancellationToken cancellationToken) =>
        UntilAsync(() => DateTimeOffset.UtcNow > lockedUntil.AddSeconds(2), cancellationToken);

    /// <summary>Sends one message to each of a number of new sessions, and returns the ids of the sessions.</summary>
    public static async Task<IReadOnlyList<string>> SendToNewSessionsAsync(
        this ServiceBusSender sender, int sessions, int messagesPerSession, CancellationToken cancellationToken)
    {
        var ids = Enumerable.Range(0, sessions).Select(_ => Guid.NewGuid().ToString()).ToArray();
        foreach (var id in ids)
        {
            await sender.SendMessagesAsync(
                Enumerable.Range(0, messagesPerSession).Select(number => new ServiceBusMessage($"{number}") { SessionId = id }), cancellationToken);
        }

        return ids;
    }

    /// <summary>
    /// Whether an operation failed because its session is gone. Since 7.21.0 the client disposes the receiver when the link
    /// ends, so it can throw <see cref="ObjectDisposedException"/> instead: https://github.com/Azure/azure-sdk-for-net/pull/62553
    /// </summary>
    public static bool IsSessionLost(Exception? exception) =>
        exception is ObjectDisposedException or ServiceBusException { Reason: ServiceBusFailureReason.SessionLockLost };

    /// <summary>
    /// Accepts a session with another client, as soon as the broker gives it away. No source says whether a lost connection frees a
    /// session at once, so this also passes when only the end of the lock does. Also for handlers.
    /// </summary>
    public static async Task<ServiceBusSessionReceiver> AcceptWhenFreeAsync(
        this ServiceBusClient client, string queue, string sessionId, CancellationToken cancellationToken)
    {
        var receiver = await Eventually.AssertAsync(
            async token =>
            {
                try
                {
                    return await client.AcceptSessionAsync(queue, sessionId, cancellationToken: token);
                }
                catch (ServiceBusException exception) when (exception.Reason == ServiceBusFailureReason.SessionCannotBeLocked)
                {
                    return null;
                }
            },
            accepted => accepted is not null,
            cancellationToken,
            HandlerLimit);
        return receiver!;
    }
}

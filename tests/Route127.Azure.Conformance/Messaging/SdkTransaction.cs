using System.Transactions;

namespace Route127.Azure.Conformance.Messaging;

/// <summary>Runs transactions of the .NET SDK, which rarely fails to start one that the server has started.</summary>
/// <remarks>
/// <para>
/// The SDK starts a transaction with the first operation in it. Rarely, it reads <c>accepted</c> instead of <c>declared</c>, and the
/// cast of the answer fails. The probable cause, not confirmed with a debugger, is that the answer arrives before the sending thread
/// has finished, and that thread then replaces it:
/// https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/AmqpLink.cs#L706-L710
/// https://github.com/Azure/azure-amqp/blob/v2.7.0/Microsoft.Azure.Amqp/Amqp/Transaction/Controller.cs#L65
/// </para>
/// <para>
/// The SDK has then sent nothing that belongs to the transaction, so doing all of it again hides no other failure:
/// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpSender.cs#L286-L298
/// The raw protocol tests of the coordinator check that the server answers with <c>declared</c>.
/// </para>
/// </remarks>
internal static class SdkTransaction
{
    /// <summary>
    /// How often a transaction may fail to start. It happens once in many thousands, so this only ends a test against a server that
    /// always gives the wrong answer.
    /// </summary>
    internal const int MaxStarts = 10;

    /// <summary>
    /// Runs a transaction in a new scope, which commits when <paramref name="body"/> completes it. Runs it again when it did not start,
    /// so <paramref name="body"/> must do nothing that it cannot repeat before its first operation in the transaction has succeeded.
    /// </summary>
    public static Task RunAsync(Func<TransactionScope, Task> body) => UntilStartedAsync(async () =>
    {
        using var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled);
        await body(scope);
    });

    /// <summary>Like <see cref="RunAsync"/>, for a test that creates and ends the transaction itself.</summary>
    public static async Task UntilStartedAsync(Func<Task> transaction)
    {
        for (var start = 1; ; start++)
        {
            try
            {
                await transaction();
                return;
            }
            catch (InvalidCastException exception) when (start < MaxStarts && IsFailedStart(exception))
            {
            }
        }
    }

    /// <summary>Whether the SDK lost the answer to the start of a transaction.</summary>
    public static bool IsFailedStart(InvalidCastException exception) =>
        exception.Message.Contains("Microsoft.Azure.Amqp.Framing.Accepted", StringComparison.Ordinal)
        && exception.Message.Contains("Microsoft.Azure.Amqp.Transaction.Declared", StringComparison.Ordinal);
}

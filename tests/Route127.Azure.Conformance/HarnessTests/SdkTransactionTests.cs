using System.Transactions;
using Microsoft.Azure.Amqp.Framing;
using Microsoft.Azure.Amqp.Transaction;
using Route127.Azure.Conformance.Messaging;

namespace Route127.Azure.Conformance.HarnessTests;

public sealed class SdkTransactionTests
{
    [Test]
    public async Task It_runs_a_transaction_that_did_not_start_again_in_a_new_scope()
    {
        var transactions = new List<Transaction>();

        await SdkTransaction.RunAsync(async scope =>
        {
            await Task.Yield();
            transactions.Add(Transaction.Current!.Clone());
            if (transactions.Count == 1)
            {
                FailToStart();
            }

            scope.Complete();
        });

        await Assert.That(string.Join(' ', transactions.Select(transaction => transaction.TransactionInformation.Status))).IsEqualTo("Aborted Committed");
    }

    [Test]
    public async Task It_gives_up_when_no_transaction_starts()
    {
        var starts = 0;

        await Assert.That(async () => await SdkTransaction.RunAsync(_ =>
        {
            starts++;
            FailToStart();
            return Task.CompletedTask;
        })).Throws<InvalidCastException>();

        await Assert.That(starts).IsEqualTo(SdkTransaction.MaxStarts);
    }

    [Test]
    public async Task It_does_not_repeat_a_transaction_that_failed_in_another_way()
    {
        var starts = 0;

        await Assert.That(async () => await SdkTransaction.RunAsync(_ =>
        {
            starts++;
            throw new InvalidCastException("Something else.");
        })).Throws<InvalidCastException>();

        await Assert.That(starts).IsEqualTo(1);
    }

    // The same cast as in the SDK, so that a change of the message does not go unnoticed.
    private static void FailToStart()
    {
        object answer = new Accepted();
        _ = (Declared)answer;
    }
}

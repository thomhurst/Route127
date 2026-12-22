using System.Collections.Concurrent;
using Route127.Testing;

namespace Route127.Azure.Broker.Tests;

public class SessionConcurrencyTests
{
    [Test]
    public async Task Cancellation_that_races_with_assignment_leaves_no_session_locked()
    {
        const int Rounds = 5_000;
        const int Workers = 4;
        await Task.WhenAll(Enumerable.Range(0, Workers).Select(_ => Task.Run(async () =>
        {
            var fixture = new SessionFixture();
            for (var round = 0; round < Rounds; round++)
            {
                using var source = new CancellationTokenSource();
                var accept = fixture.StartAccept(source.Token);
                using var barrier = new Barrier(2);
                var send = Task.Run(() =>
                {
                    barrier.SignalAndWait();
                    fixture.Send();
                });
                barrier.SignalAndWait();
                source.Cancel();
                await send;

                try
                {
                    (await accept).Value!.Release();
                }
                catch (OperationCanceledException)
                {
                }

                // Free in both cases, with its message.
                var held = fixture.Accept(null);
                fixture.Receive(held, credit: 1, ReceiveMode.ReceiveAndDelete);
                held.Release();
            }

            await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
        })));
    }

    [Test]
    public async Task Session_has_one_receiver_at_a_time_and_its_messages_stay_in_order()
    {
        const int Sessions = 8;
        const int MessagesPerSession = 2_000;
        const int Receivers = 6;
        var fixture = new SessionFixture(maxDeliveryCount: int.MaxValue);
        var holders = new int[Sessions];
        var next = new int[Sessions];
        var problems = new ConcurrentQueue<string>();
        var remaining = Sessions * MessagesPerSession;
        using var done = new CancellationTokenSource();

        // Every message carries its position in the session.
        var senders = Enumerable.Range(0, Sessions).Select(session => Task.Run(() =>
        {
            for (var i = 0; i < MessagesPerSession; i++)
            {
                fixture.Send(session.ToString(), new EncodedMessage(BitConverter.GetBytes(i), default));
            }
        }));
        var receivers = Enumerable.Range(0, Receivers).Select(seed => Task.Run(async () =>
        {
            var random = new Random(seed);
            while (true)
            {
                ISessionLock held;
                try
                {
                    held = BrokerFixture.Require(await fixture.Sessions.AcceptAsync(null, TimeSpan.FromDays(1), done.Token));
                }
                catch (OperationCanceledException)
                {
                    return;
                }

                var session = int.Parse(held.SessionId);
                if (Interlocked.Increment(ref holders[session]) != 1)
                {
                    problems.Enqueue($"Session {session} has two receivers.");
                }

                var (sink, consumer) = fixture.Receive(held, credit: 10);
                consumer.UpdateCredit(0, drain: false);
                foreach (var delivery in sink.Deliveries)
                {
                    var position = BitConverter.ToInt32(delivery.Message.Bytes.Span);
                    if (position != next[session])
                    {
                        problems.Enqueue($"Session {session} delivers {position} instead of {next[session]}.");
                    }

                    // The rest goes back with the abandoned message, or when the lock is released.
                    if (random.Next(10) == 0)
                    {
                        fixture.Settle(delivery, SettlementKind.Abandon, held.SessionId);
                        break;
                    }

                    if (fixture.Settle(delivery, SettlementKind.Complete, held.SessionId) != BrokerErrorCode.None)
                    {
                        problems.Enqueue($"Session {session} lost its lock.");
                    }

                    next[session]++;
                    if (Interlocked.Decrement(ref remaining) == 0)
                    {
                        done.Cancel();
                    }
                }

                Interlocked.Decrement(ref holders[session]);
                held.Release();
            }
        }));

        await Task.WhenAll([.. senders, .. receivers]);

        await Assert.That(problems).IsEmpty();
        await Assert.That(next.All(count => count == MessagesPerSession)).IsTrue();
        await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
    }

    [Test]
    public async Task A_million_sessions_that_are_used_once_leave_nothing_behind()
    {
        const int Rounds = 100;
        const int SessionsPerRound = 10_000;
        var fixture = new SessionFixture();
        var message = TestMessages.CreateText();
        var idle = fixture.Sessions.Capacity;

        for (var round = 0; round < Rounds; round++)
        {
            for (var i = 0; i < SessionsPerRound; i++)
            {
                fixture.Send($"{round}-{i}", message);
            }

            for (var i = 0; i < SessionsPerRound; i++)
            {
                var held = fixture.Accept(null);
                var (sink, _) = fixture.Receive(held, credit: 1);
                fixture.Settle(sink.Deliveries.Single(), sessionId: null);
                held.Release();
            }
        }

        await Assert.That(fixture.Sessions.Count).IsEqualTo(0);
        await Assert.That(fixture.Entity.LockCounts).IsEqualTo((0, 0));
        await Assert.That(fixture.Sessions.Capacity).IsLessThan(idle + 10_000);
        await Assert.That(fixture.Timers.Created.Single().IsSet).IsFalse();
    }
}

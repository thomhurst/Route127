// Adapted from Azure/amqpnetlite at ce7890743859d5d6a414ef83fe3979014ccb7737
//   test/Common/ProtocolTests.cs (SmallSessionWindowTest)
// Only Never_sends_beyond_a_small_window_also_when_the_ids_wrap is adapted, and it is changed: it calls the outbox directly.
// The notice of the original:
//
// Copyright (c) Microsoft Corporation
// All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this
// file except in compliance with the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0
//
// THIS CODE IS PROVIDED *AS IS* BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
// EITHER EXPRESS OR IMPLIED, INCLUDING WITHOUT LIMITATION ANY IMPLIED WARRANTIES OR
// CONDITIONS OF TITLE, FITNESS FOR A PARTICULAR PURPOSE, MERCHANTABLITY OR
// NON-INFRINGEMENT.
//
// See the Apache Version 2.0 License for specific language governing permissions and
// limitations under the License.

using System.Buffers;
using System.IO.Pipelines;
using System.Runtime.CompilerServices;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Route127.Testing;
using Route127.Tests.Shared;

namespace Route127.Amqp.Server.Tests;

/// <summary>
/// The order and the limits of what a connection writes. Most tests queue everything before the writer starts, so the order
/// does not depend on timing.
/// </summary>
public class ConnectionOutboxTests
{
    [Test]
    public async Task Control_frames_pass_transfers_that_were_queued_earlier()
    {
        var test = new OutboxTest();
        var link = test.CreateLink(0);
        test.Send(link, "a");
        test.Send(link, "b");
        test.Outbox.TrySend(test.Session, new AmqpDisposition { First = 1 });
        test.Outbox.SendFlow(test.Session, link: null);

        test.Start();

        await Assert.That(string.Join(' ', (await test.ReadCodesAsync(4)).Select(code => $"{code:x}"))).IsEqualTo("15 13 14 14");
    }

    [Test]
    public async Task Detach_waits_for_the_transfers_of_its_own_link_only()
    {
        var test = new OutboxTest();
        var first = test.CreateLink(1);
        var second = test.CreateLink(2);
        test.Send(first, "a1");
        test.Send(first, "a2");
        for (var i = 0; i < 4; i++)
        {
            test.Send(second, $"b{i}");
        }

        test.Outbox.SendAfterTransfers(first, new TrailingFrame.Detach(new AmqpErrorInfo("amqp:not-found", "gone")));
        var isAccepted = test.TrySend(first, "too late");

        test.Start();

        await Assert.That(isAccepted).IsFalse();
        await Assert.That(await test.DescribeAsync(7)).IsEqualTo("1:a1 2:b0 1:a2 2:b1 detach(1) 2:b2 2:b3");
    }

    [Test]
    public async Task Detach_of_an_idle_link_goes_first()
    {
        var test = new OutboxTest();
        test.Send(test.CreateLink(1), "a");
        test.Outbox.SendAfterTransfers(test.CreateLink(2), new TrailingFrame.Detach(null));

        test.Start();

        await Assert.That(await test.DescribeAsync(2)).IsEqualTo("detach(2) 1:a");
    }

    [Test]
    public async Task A_drain_answer_follows_the_transfers_and_counts_them()
    {
        var test = new OutboxTest();
        var link = test.CreateLink(1);
        test.Send(link, "a");
        test.Send(link, "b");
        test.Outbox.SendAfterTransfers(link, new TrailingFrame.Flow(new LinkFlow(1, DeliveryCount: 10, LinkCredit: 0, Drain: true)));
        test.Outbox.SendFlow(test.Session, link: null);

        test.Start();

        var early = (await test.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();
        await test.Received.ReadAsync(AmqpDescriptor.Transfer);
        await test.Received.ReadAsync(AmqpDescriptor.Transfer);
        var drained = (await test.Received.ReadAsync(AmqpDescriptor.Flow)).Flow();
        await Assert.That(early.NextOutgoingId).IsEqualTo(1u);
        await Assert.That(drained).IsEqualTo(new FlowFields(0, 65_536, 3, 65_536, 1, 10, 0, Drain: true, Echo: false));
    }

    [Test]
    public async Task Repeated_drain_answers_do_not_pile_up_while_the_window_is_closed()
    {
        var test = new OutboxTest(window: 1);
        var link = test.CreateLink(1);
        test.Outbox.TryEnqueue(link, new LinkTransfer { DeliveryTag = "a"u8, Payload = new byte[100_000] });
        for (var i = 1u; i <= 10_000; i++)
        {
            test.Outbox.SendAfterTransfers(link, new TrailingFrame.Flow(new LinkFlow(1, DeliveryCount: i, LinkCredit: 0, Drain: true)));
        }

        // The delivery and one answer.
        await Assert.That(link.ItemCount).IsEqualTo(2);

        test.Start();
        await Assert.That((await test.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().More).IsTrue();
        test.Outbox.UpdateWindow(test.Session, clientNextIncomingId: 2, clientIncomingWindow: 100);

        await Assert.That((await test.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().More).IsFalse();
        await Assert.That((await test.Received.ReadAsync(AmqpDescriptor.Flow)).Flow().DeliveryCount).IsEqualTo(10_000u);
        await test.CompleteAsync();
        await Assert.That(await test.Received.ReadToEndAsync()).IsEqualTo(0);
    }

    [Test]
    public async Task A_drain_answer_stays_before_the_deliveries_that_follow_it()
    {
        var test = new OutboxTest();
        var link = test.CreateLink(1);
        test.Send(link, "a");
        SendDrainAnswer(1);
        test.Send(link, "b");
        SendDrainAnswer(2);
        SendDrainAnswer(3);
        test.Outbox.SendAfterTransfers(link, new TrailingFrame.Detach(null));

        test.Start();

        await test.Received.ReadAsync(AmqpDescriptor.Transfer);
        await Assert.That((await test.Received.ReadAsync(AmqpDescriptor.Flow)).Flow().DeliveryCount).IsEqualTo(1u);
        await test.Received.ReadAsync(AmqpDescriptor.Transfer);
        await Assert.That((await test.Received.ReadAsync(AmqpDescriptor.Flow)).Flow().DeliveryCount).IsEqualTo(3u);
        await test.Received.ReadAsync(AmqpDescriptor.Detach);

        void SendDrainAnswer(uint deliveryCount) => test.Outbox.SendAfterTransfers(
            link, new TrailingFrame.Flow(new LinkFlow(1, deliveryCount, LinkCredit: 0, Drain: true)));
    }

    [Test]
    public async Task Links_take_turns_and_share_the_delivery_ids()
    {
        var test = new OutboxTest();
        var links = new[] { test.CreateLink(0), test.CreateLink(1), test.CreateLink(2) };
        foreach (var link in links)
        {
            for (var i = 0; i < 20; i++)
            {
                test.Send(link, $"{i}");
            }
        }

        test.Start();

        for (var i = 0u; i < 60; i++)
        {
            var transfer = (await test.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer();
            await Assert.That((transfer.Handle, transfer.DeliveryId, Encoding.ASCII.GetString(transfer.Payload))).IsEqualTo((i % 3, i, $"{i / 3}"));
        }

        await Assert.That(string.Join(' ', links[1].Started.Take(3))).IsEqualTo("(1, 0) (4, 1) (7, 2)");
    }

    [Test]
    [Arguments(0, 0)]
    [Arguments(0, 432)]
    [Arguments(0, 433)]
    [Arguments(500, 0)]
    [Arguments(500, 3000)]
    [Arguments(10, 200_000)]
    public async Task Splits_a_delivery_into_frames_that_the_client_accepts(int prefixLength, int payloadLength)
    {
        var test = new OutboxTest(maxFrameSize: 512);
        var content = Enumerable.Range(0, prefixLength + payloadLength).Select(i => (byte)(i * 7 / 3)).ToArray();
        test.Outbox.TryEnqueue(test.CreateLink(5), new LinkTransfer
        {
            DeliveryTag = "0123456789abcdef0123456789abcdef"u8,
            MessageFormat = 7,
            Settled = true,
            Prefix = content.AsSpan(0, prefixLength),
            Payload = content.AsMemory(prefixLength),
        });

        test.Start();

        var received = new List<byte>();
        for (var isFirst = true; ; isFirst = false)
        {
            var frame = await test.Received.ReadAsync(AmqpDescriptor.Transfer);
            var transfer = frame.Transfer();
            received.AddRange(transfer.Payload);
            await Assert.That(frame.Size).IsLessThanOrEqualTo(512);
            await Assert.That((transfer.DeliveryId, transfer.Tag, transfer.MessageFormat, transfer.Settled)).IsEqualTo(
                isFirst ? (0u, "0123456789abcdef0123456789abcdef", 7u, true) : (null, null, null, true));
            if (!transfer.More)
            {
                break;
            }
        }

        await Assert.That(received.SequenceEqual(content)).IsTrue();
    }

    [Test]
    public async Task Rejects_a_tag_that_is_too_long()
    {
        var test = new OutboxTest();

        await Assert.That(() => test.Outbox.TryEnqueue(test.CreateLink(0), new LinkTransfer { DeliveryTag = new byte[33] })).Throws<ArgumentException>();
    }

    [Test]
    public async Task Refuses_deliveries_while_the_session_window_is_closed()
    {
        var test = new OutboxTest(window: 2);
        var link = test.CreateLink(0);

        var accepted = new[] { test.TrySend(link, "a"), test.TrySend(link, "b"), test.TrySend(link, "c") };
        test.Start();
        await test.ReadCodesAsync(2);
        test.Outbox.NotifyWritable();
        var callsWhileClosed = link.Writable;
        var isAcceptedWhileClosed = test.TrySend(link, "c");
        test.Outbox.UpdateWindow(test.Session, clientNextIncomingId: 3, clientIncomingWindow: 2);
        test.Outbox.NotifyWritable();

        await Assert.That(string.Join(' ', accepted)).IsEqualTo("True True False");
        await Assert.That(callsWhileClosed).IsEqualTo(0);
        await Assert.That(isAcceptedWhileClosed).IsFalse();
        await Assert.That(link.Writable).IsEqualTo(1);
        await Assert.That(test.TrySend(link, "c")).IsTrue();
        await Assert.That((await test.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().DeliveryId).IsEqualTo(2u);
    }

    [Test]
    public async Task Continues_a_delivery_when_the_window_opens_again()
    {
        var test = new OutboxTest(maxFrameSize: 512, window: 2);
        var link = test.CreateLink(0);
        test.Outbox.TryEnqueue(link, new LinkTransfer { DeliveryTag = "t"u8, Payload = new byte[432 * 3] });
        test.Outbox.SendAfterTransfers(link, new TrailingFrame.Detach(null));
        test.Start();
        await test.ReadCodesAsync(2);

        // A control frame does not need the window.
        test.Outbox.SendFlow(test.Session, link: null);
        await Assert.That((await test.Received.ReadAsync(AmqpDescriptor.Flow)).Flow().NextOutgoingId).IsEqualTo(3u);
        test.Outbox.UpdateWindow(test.Session, clientNextIncomingId: 3, clientIncomingWindow: 1);

        var last = (await test.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer();
        await Assert.That((last.DeliveryId, last.More)).IsEqualTo((null, false));
        await test.Received.ReadAsync(AmqpDescriptor.Detach);
    }

    // Same scenario as SmallSessionWindowTest in
    // https://github.com/Azure/amqpnetlite/blob/ce7890743859d5d6a414ef83fe3979014ccb7737/test/Common/ProtocolTests.cs#L1160
    [Test]
    [Arguments(1u)]
    [Arguments(uint.MaxValue - 100)]
    public async Task Never_sends_beyond_a_small_window_also_when_the_ids_wrap(uint firstId)
    {
        const uint Window = 37;
        const int Total = 8000;
        var test = new OutboxTest(window: Window);
        test.Session.NextOutgoingId = firstId;
        var links = Enumerable.Range(0, 8).Select(i => test.CreateLink((uint)i)).ToArray();
        test.Start();
        var sent = 0;

        for (var received = 0; received < Total;)
        {
            while (sent < Total && test.TrySend(links[sent % links.Length], $"{sent}"))
            {
                sent++;
            }

            await Assert.That(sent - received).IsEqualTo((int)Math.Min(Window, Total - received));
            while (received < sent)
            {
                await test.Received.ReadAsync(AmqpDescriptor.Transfer);
                received++;
            }

            test.Outbox.UpdateWindow(test.Session, unchecked(firstId + (uint)received), Window);
        }
    }

    [Test]
    [Arguments(1u, 5000u, 5000u)]
    [Arguments(11u, 5000u, 5000u)]
    [Arguments(6u, 5000u, 4995u)]
    [Arguments(6u, 3u, 0u)]
    [Arguments(1u, uint.MaxValue, uint.MaxValue)]
    [Arguments(null, 5000u, 4990u)]
    [Arguments(20u, 5000u, 5000u)]
    public async Task Calculates_the_window_from_the_clients_flow(uint? nextIncomingId, uint incomingWindow, uint expected)
    {
        // The id of the next frame is 11, except in the cases in which nothing has been sent yet.
        var session = new SessionWindow(0, 0, 0, new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget()))) { NextOutgoingId = nextIncomingId == 1 ? 1u : 11u };

        session.UpdateRemoteWindow(nextIncomingId, incomingWindow);

        await Assert.That(session.RemoteWindow).IsEqualTo(expected);
    }

    [Test]
    [Arguments(1, ConnectionOutbox.HighWaterDeliveries)]
    [Arguments(1024, ConnectionOutbox.HighWaterBytes / 1024)]
    public async Task Refuses_deliveries_above_the_high_water_mark_until_half_is_left(int length, int expected)
    {
        var test = new OutboxTest(window: 1_000_000);
        var link = test.CreateLink(0);
        var payload = new byte[length];
        var count = 0;
        while (test.Outbox.TryEnqueue(link, new LinkTransfer { Payload = payload }))
        {
            count++;
        }

        await Assert.That(count).IsEqualTo(expected);
        await Assert.That(test.Outbox.IsAboveHighWaterMark).IsTrue();
        test.Outbox.NotifyWritable();
        await Assert.That(link.Writable).IsEqualTo(0);

        test.Start();
        await test.ReadCodesAsync(count);

        // The writer has woken the read loop, which then tells the link.
        await Eventually.IsTrueAsync(() => test.Wakes > 0);
        await Assert.That(test.Outbox.IsAboveHighWaterMark).IsFalse();
        test.Outbox.NotifyWritable();
        test.Outbox.NotifyWritable();
        await Assert.That(link.Writable).IsEqualTo(1);
        await Assert.That(test.Outbox.TryEnqueue(link, new LinkTransfer { Payload = payload })).IsTrue();
    }

    [Test]
    public async Task A_client_that_does_not_read_stops_the_writer_and_nothing_else()
    {
        var test = new OutboxTest(window: 1_000_000);
        var link = test.CreateLink(0);
        test.Start();
        while (test.Outbox.TryEnqueue(link, new LinkTransfer { Payload = new byte[4096] }))
        {
            // The transport takes about 64 KB. That is not enough to get down to half of the mark.
        }

        // None of these calls blocks.
        test.Outbox.SendFlow(test.Session, link: null);
        await Assert.That(test.Outbox.IsAboveHighWaterMark).IsTrue();
        test.Outbox.Discard(link);
        await Assert.That(test.Outbox.IsAboveHighWaterMark).IsFalse();
        await Assert.That(test.Writer!.IsCompleted).IsFalse();

        test.Outbox.Abort();
        await test.Writer!.WaitAsync(TimeSpan.FromSeconds(30));
    }

    [Test]
    public async Task Abort_does_nothing_when_a_stream_output_is_completed()
    {
        var test = new OutboxTest();
        test.Outbox.SendFlow(test.Session, link: null);
        test.Start(PipeWriter.Create(new MemoryStream()));
        await test.CompleteAsync();

        await Assert.That(test.Outbox.Abort).ThrowsNothing();
    }

    [Test]
    public async Task Abort_does_nothing_while_a_stream_output_completes()
    {
        var test = new OutboxTest();
        var stream = new HeldStream { HoldsDispose = true };
        test.Start(PipeWriter.Create(stream));
        test.Outbox.Complete();

        // The writer has disposed its token source by now, but the output is not completed yet.
        await stream.Held.WaitAsync(TimeSpan.FromSeconds(30));
        await Assert.That(test.Outbox.Abort).ThrowsNothing();
        await Assert.That(test.Outbox.IsWriterEnded).IsFalse();

        stream.Release();
        await test.CompleteAsync();
    }

    [Test]
    public async Task One_abort_stops_a_writer_that_waits_for_a_stream()
    {
        var test = new OutboxTest();
        var stream = new HeldStream { HoldsWrites = true };
        test.Outbox.SendFlow(test.Session, link: null);
        test.Start(PipeWriter.Create(stream));
        await stream.Held.WaitAsync(TimeSpan.FromSeconds(30));

        test.Outbox.Abort();

        await Assert.That(await test.Writer!.WaitAsync(TimeSpan.FromSeconds(30))).IsNull();
        await Assert.That(stream.Writes).IsEqualTo(1);
    }

    [Test]
    public async Task Ending_a_session_drops_its_transfers_and_keeps_the_others()
    {
        var test = new OutboxTest();
        var other = new SessionWindow(channel: 1, nextIncomingId: 0, remoteIncomingWindow: 100, new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget())));
        var link = test.CreateLink(0);
        var otherLink = new TestQueue(other, 0);
        test.Send(link, "a");
        test.Send(otherLink, "b");
        test.Outbox.StopSession(test.Session);
        var isAccepted = test.TrySend(link, "c");
        test.Outbox.SendAfterTransfers(link, new TrailingFrame.Detach(null));
        test.Outbox.SendEnd(test.Session, error: null);

        test.Start();

        await Assert.That(isAccepted).IsFalse();
        await test.Received.ReadAsync(AmqpDescriptor.End);
        var transfer = await test.Received.ReadAsync(AmqpDescriptor.Transfer);
        await Assert.That(transfer.Channel).IsEqualTo((ushort)1);
        await test.CompleteAsync();
        await Assert.That(await test.Received.ReadToEndAsync()).IsEqualTo(0);
    }

    [Test]
    public async Task Discarding_a_link_in_the_middle_of_a_delivery_frees_its_room()
    {
        var test = new OutboxTest(maxFrameSize: 512, window: 1);
        var link = test.CreateLink(0);
        var other = test.CreateLink(1);
        test.Outbox.TryEnqueue(link, new LinkTransfer { Payload = new byte[ConnectionOutbox.HighWaterBytes] });
        var isRefused = !test.TrySend(other, "b");
        test.Start();
        await test.Received.ReadAsync(AmqpDescriptor.Transfer);

        test.Outbox.Discard(link);
        test.Outbox.UpdateWindow(test.Session, 2, 1);
        test.Outbox.NotifyWritable();

        await Assert.That(isRefused).IsTrue();
        await Assert.That(other.Writable).IsEqualTo(1);
        await Assert.That(test.Outbox.IsAboveHighWaterMark).IsFalse();
        test.Send(other, "b");
        await Assert.That((await test.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().Handle).IsEqualTo(1u);
    }

    [Test]
    public async Task Only_the_close_frame_follows_a_stop()
    {
        var test = new OutboxTest(maxFrameSize: 512);
        var link = test.CreateLink(0);
        test.Send(link, "a");
        test.Outbox.Stop();
        test.Outbox.SendFlow(test.Session, link: null);
        test.Outbox.SendEnd(test.Session, error: null);
        test.Outbox.SendClose(new AmqpErrorInfo("amqp:connection:forced", new string('d', 1000)));
        test.Outbox.SendFlow(test.Session, link: null);
        test.Outbox.SendHeartbeat();
        var isAccepted = test.TrySend(link, "b");

        test.Start();
        await test.CompleteAsync();

        // The text was too long for the client, so only the condition is left.
        var close = await test.Received.ReadAsync(AmqpDescriptor.Close);
        await Assert.That((close.Condition, close.Description, isAccepted)).IsEqualTo(("amqp:connection:forced", null, false));
        await Assert.That(await test.Received.ReadToEndAsync()).IsEqualTo(0);
    }

    [Test]
    public async Task Producers_on_many_threads_lose_and_mix_nothing()
    {
        const int Producers = 8;
        const int Deliveries = 2000;
        var test = new OutboxTest(maxFrameSize: 512, window: 1000);
        var links = Enumerable.Range(0, Producers).Select(i => test.CreateLink((uint)i)).ToArray();
        test.Start();
        var producers = links.Select(link => Task.Run(async () =>
        {
            for (var i = 0; i < Deliveries; i++)
            {
                // Between one and three frames.
                var payload = Enumerable.Repeat((byte)i, 1 + (i % 1200)).ToArray();
                while (!test.Outbox.TryEnqueue(link, new LinkTransfer { DeliveryTag = Encoding.ASCII.GetBytes($"{i}"), Payload = payload }))
                {
                    await Task.Yield();
                }

                if (i % 10 == 0)
                {
                    test.Outbox.SendFlow(test.Session, link: null);
                }
            }
        })).ToArray();

        var nextDelivery = new int[Producers];
        var partial = new int[Producers];
        var nextId = 0u;
        var frames = 0u;
        var errors = new List<string>();
        while (nextDelivery.Sum() < Producers * Deliveries)
        {
            var frame = await test.Received.ReadAsync();
            if (frame.Code == AmqpDescriptor.Flow)
            {
                // A flow reports exactly the transfers before it.
                if (frame.Flow().NextOutgoingId != frames + 1)
                {
                    errors.Add($"flow after {frames} frames");
                }

                continue;
            }

            var transfer = frame.Transfer();
            frames++;
            var expected = nextDelivery[transfer.Handle];
            if (partial[transfer.Handle] == 0 && (transfer.DeliveryId != nextId++ || transfer.Tag != $"{expected}"))
            {
                errors.Add($"delivery {transfer.DeliveryId} {transfer.Tag}");
            }

            partial[transfer.Handle] += transfer.Payload.Length;
            if (transfer.Payload.Any(value => value != (byte)expected))
            {
                errors.Add($"payload of {transfer.Handle}:{expected}");
            }

            if (!transfer.More)
            {
                if (partial[transfer.Handle] != 1 + (expected % 1200))
                {
                    errors.Add($"length of {transfer.Handle}:{expected}");
                }

                partial[transfer.Handle] = 0;
                nextDelivery[transfer.Handle]++;
            }

            if (frames % 100 == 0)
            {
                test.Outbox.UpdateWindow(test.Session, frames + 1, 1000);
            }
        }

        await Task.WhenAll(producers);
        await Assert.That(errors).IsEmpty();
    }

    // The outbox accepts 1,000 deliveries, and they can all be on one link. Each link must not keep the memory for that.
    [Test]
    [Arguments("written")]
    [Arguments("discard")]
    public async Task Links_that_were_full_keep_no_memory_for_their_items(string end)
    {
        const int Links = 50;
        var test = new OutboxTest(window: 1_000_000);
        test.Start();
        for (var handle = 0u; handle < Links; handle++)
        {
            var link = test.CreateLink(handle);

            // The lock keeps the writer away until the queue is full.
            int peak;
            lock (test.Outbox.Lock)
            {
                for (var i = 0; i < ConnectionOutbox.HighWaterDeliveries; i++)
                {
                    test.Send(link, "a");
                    test.Outbox.SendAfterTransfers(link, new TrailingFrame.Flow(new LinkFlow(handle, (uint)i, LinkCredit: 0, Drain: true)));
                }

                peak = test.Outbox.ItemCapacity;
                if (end == "discard")
                {
                    // Also the case that the writer has the lock next and finds nothing.
                    test.Outbox.Discard(link);
                }
            }

            if (end == "written")
            {
                await test.ReadCodesAsync(2 * ConnectionOutbox.HighWaterDeliveries);
            }

            await Assert.That(peak).IsGreaterThanOrEqualTo(2 * ConnectionOutbox.HighWaterDeliveries);
            await Assert.That(link.ItemCount).IsEqualTo(0);
            await Assert.That(test.Outbox.ItemCapacity).IsLessThanOrEqualTo(QueuedItems.KeptCapacity);
        }

        await test.CompleteAsync();
    }

    // The broker lets go of a message that it sends settled, and nobody keeps a response, so only the outbox can count them.
    [Test]
    [Arguments("written", true)]
    [Arguments("written", false)]
    [Arguments("discard", true)]
    [Arguments("discard", false)]
    [Arguments("end", true)]
    [Arguments("end", false)]
    [Arguments("stop", true)]
    [Arguments("stop", false)]
    [Arguments("complete", true)]
    [Arguments("complete", false)]
    public async Task Deliveries_that_nobody_else_counts_count_until_they_are_written_or_dropped(string end, bool settled)
    {
        const int Count = 50;
        const int Length = 1000;
        const long Cost = Count * (Length + ConnectionOutbox.CountedDeliveryCost);
        var test = new OutboxTest();
        var link = test.CreateLink(0);
        for (var i = 0; i < Count; i++)
        {
            test.Outbox.TryEnqueue(link, new LinkTransfer { Settled = settled, CountsWhileQueued = !settled, Payload = new byte[Length] });
        }

        await Assert.That(test.Memory.Used).IsEqualTo(Cost / ConnectionOutbox.CountedBlockSize * ConnectionOutbox.CountedBlockSize);

        switch (end)
        {
            case "written":
                test.Start();
                await test.ReadCodesAsync(Count);
                break;
            case "discard":
                test.Outbox.Discard(link);
                break;
            case "end":
                test.Outbox.StopSession(test.Session);
                break;
            case "stop":
                test.Outbox.Stop();
                break;
            case "complete":
                test.Outbox.Complete();
                break;
        }

        await Assert.That(test.Memory.Used).IsEqualTo(0);

        // The links and sessions of a closed connection end after its outbox, and must not give the bytes back again.
        test.Outbox.Discard(link);
        test.Outbox.StopSession(test.Session);
        await Assert.That(test.Memory.Used).IsEqualTo(0);
    }

    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task A_counted_delivery_counts_completely_until_its_last_frame_was_taken(bool settled)
    {
        const int Length = 100_000;
        const long Charge = (Length + ConnectionOutbox.CountedDeliveryCost) / ConnectionOutbox.CountedBlockSize * ConnectionOutbox.CountedBlockSize;
        var test = new OutboxTest(window: 1);
        var link = test.CreateLink(0);
        test.Outbox.TryEnqueue(link, new LinkTransfer { Settled = settled, CountsWhileQueued = !settled, Payload = new byte[Length] });
        test.Start();
        await test.Received.ReadAsync(AmqpDescriptor.Transfer);
        await Assert.That(test.Memory.Used).IsEqualTo(Charge);

        test.Outbox.Discard(link);

        await Assert.That(test.Memory.Used).IsEqualTo(0);
    }

    // The payload of a message is a slice behind the sections that the prefix replaces, and it keeps those in memory too.
    [Test]
    public async Task A_settled_delivery_counts_the_whole_arrays_that_it_keeps()
    {
        const int Stored = 100_000;
        const int Replaced = 60_000;
        var test = new OutboxTest();
        var link = test.CreateLink(0);
        test.Outbox.TryEnqueue(link, new LinkTransfer
        {
            Settled = true,
            Prefix = new byte[Replaced],
            Payload = new byte[Stored].AsMemory(Replaced),
        });

        // The outbox may only add to these: the array for the prefix comes from a pool and can be larger.
        await Assert.That(test.Memory.Used).IsGreaterThan(Stored + Replaced - ConnectionOutbox.CountedBlockSize);

        test.Outbox.Discard(link);

        await Assert.That(test.Memory.Used).IsEqualTo(0);
    }

    [Test]
    public async Task Unsettled_deliveries_do_not_count_twice()
    {
        var test = new OutboxTest();
        test.Outbox.TryEnqueue(test.CreateLink(0), new LinkTransfer { DeliveryTag = "a"u8, Payload = new byte[100_000] });

        await Assert.That(test.Memory.Calls).IsEqualTo(0);
    }

    [Test]
    public async Task A_settled_delivery_counts_both_arrays_and_a_fixed_cost()
    {
        const int Count = 200;
        const int Length = 1024;
        var test = new OutboxTest();
        var link = test.CreateLink(0);
        var tag = new byte[16];
        var prefix = new byte[60];
        for (var i = 0; i < Count; i++)
        {
            test.Outbox.TryEnqueue(link, new LinkTransfer { Settled = true, DeliveryTag = tag, Prefix = prefix, Payload = new byte[Length] });
        }

        // The pool decides the size of the array that holds the tag and the prefix.
        var head = ArrayPool<byte>.Shared.Rent(tag.Length + prefix.Length);
        var cost = Count * (long)(Length + head.Length + ConnectionOutbox.CountedDeliveryCost);
        ArrayPool<byte>.Shared.Return(head);
        await Assert.That(test.Memory.Used).IsEqualTo(cost / ConnectionOutbox.CountedBlockSize * ConnectionOutbox.CountedBlockSize);
    }

    // Computed instead of measured, because what a runtime allocates for the same code can change.
    [Test]
    public async Task The_fixed_cost_of_a_settled_delivery_covers_its_item_and_the_headers_of_its_arrays()
    {
        // The header, the method table and the length, on a 64-bit runtime.
        const int ArrayHeader = 24;

        // The array of the items doubles when it is full, so up to half of it is empty.
        var needed = (2 * Unsafe.SizeOf<QueuedItems.Slot>()) + (2 * ArrayHeader);

        await Assert.That(needed).IsBetween(ConnectionOutbox.CountedDeliveryCost / 2, ConnectionOutbox.CountedDeliveryCost);
    }

    [Test]
    [Arguments(512u, 1)]
    [Arguments(512u, 7)]
    [Arguments(512u, 455)]
    [Arguments(512u, 5000)]
    [Arguments(65_536u, 5000)]
    [Arguments(65_536u, ChunkedContent.ChunkSize)]
    public async Task A_large_delivery_has_the_same_frames_as_one_in_one_block(uint maxFrameSize, int chunkSize)
    {
        var content = ChunkedContent.CreateBytes(maxFrameSize == 512 ? 5_000 : 300_000);

        // Frames end in the prefix, in the first block, between that and the chunks, and at both ends of a chunk.
        foreach (var (prefix, first) in ((int, int)[])[(0, 0), (37, 0), (0, 300), (37, 300), (1000, 1500)])
        {
            var expected = await SendAsync(prefix, content.AsMemory(prefix), null);
            var actual = await SendAsync(
                prefix, content.AsMemory(prefix, first), ChunkedContent.Split(content.AsSpan(prefix + first), chunkSize));

            await Assert.That(string.Join(' ', actual.Select(frame => frame.Payload.Length)))
                .IsEqualTo(string.Join(' ', expected.Select(frame => frame.Payload.Length)));
            await Assert.That(actual.SelectMany(frame => frame.Payload).SequenceEqual(content)).IsTrue();
        }

        async Task<List<TransferFields>> SendAsync(int prefix, ReadOnlyMemory<byte> payload, ReadOnlySequence<byte>? rest)
        {
            var test = new OutboxTest(maxFrameSize);
            var link = test.CreateLink(0);
            test.Outbox.TryEnqueue(link, new LinkTransfer
            {
                Prefix = content.AsSpan(0, prefix),
                Payload = payload,
                Rest = (ReadOnlySequenceSegment<byte>?)rest?.Start.GetObject(),
                RestLength = (int)(rest?.Length ?? 0),
            });
            test.Start();
            var frames = new List<TransferFields>();
            do
            {
                frames.Add((await test.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer());
            }
            while (frames[^1].More);

            await test.CompleteAsync();
            return frames;
        }
    }

    // The transport takes about 64 KB, so most of the large delivery still waits when the small one is queued.
    [Test]
    public async Task A_small_delivery_on_another_link_goes_between_the_frames_of_a_large_one()
    {
        var test = new OutboxTest();
        var large = test.CreateLink(1);
        var small = test.CreateLink(2);
        await Assert.That(test.TrySendLarge(large)).IsTrue();
        test.Start();
        await Assert.That((await test.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().More).IsTrue();

        // A large delivery does not make the outbox full.
        await Assert.That(test.Outbox.IsAboveHighWaterMark).IsFalse();
        await Assert.That(test.TrySend(small, "small")).IsTrue();

        var frames = new List<TransferFields>();
        do
        {
            frames.Add((await test.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer());
        }
        while (frames[^1].Handle == 2 || frames[^1].More);

        await Assert.That(frames.Count(frame => frame.Handle == 2 && !frame.More)).IsEqualTo(1);
    }

    [Test]
    [Arguments("sent")]
    [Arguments("detach")]
    [Arguments("end")]
    public async Task A_second_large_delivery_waits_for_the_first_one(string end)
    {
        var test = new OutboxTest();
        var other = new SessionWindow(
            channel: 1, nextIncomingId: 0, remoteIncomingWindow: 5000, new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget())));
        var first = test.CreateLink(1);
        var second = new TestQueue(other, 2);
        await Assert.That(test.TrySendLarge(first)).IsTrue();
        await Assert.That(test.TrySendLarge(second)).IsFalse();
        test.Outbox.NotifyWritable();
        await Assert.That(second.Writable).IsEqualTo(0);

        switch (end)
        {
            case "detach":
                test.Outbox.Discard(first);
                break;
            case "end":
                test.Outbox.StopSession(test.Session);
                break;
            default:
                test.Start();
                while ((await test.Received.ReadAsync(AmqpDescriptor.Transfer)).Transfer().More)
                {
                }

                break;
        }

        await Eventually.IsTrueAsync(() => test.Wakes > 0);
        test.Outbox.NotifyWritable();
        await Assert.That(second.Writable).IsEqualTo(1);
        await Assert.That(test.TrySendLarge(second)).IsTrue();
    }

    // A link can have both kinds. The small one that was refused must not wait for the large one that is queued.
    [Test]
    public async Task A_link_with_a_refused_small_delivery_does_not_wait_for_the_large_one()
    {
        var test = new OutboxTest(window: 1);
        var first = test.CreateLink(1);
        var second = test.CreateLink(2);
        await Assert.That(test.TrySendLarge(first)).IsTrue();
        await Assert.That(test.TrySendLarge(second)).IsFalse();
        await Assert.That(test.TrySend(second, "small")).IsFalse();

        test.Outbox.UpdateWindow(test.Session, clientNextIncomingId: 0, clientIncomingWindow: 100);
        test.Outbox.NotifyWritable();

        await Assert.That(second.Writable).IsEqualTo(1);
        await Assert.That(test.TrySend(second, "small")).IsTrue();
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task A_large_delivery_that_nobody_else_counts_counts_with_its_chunks_until_it_ends(bool isStarted)
    {
        var test = new OutboxTest(window: 1);
        var link = test.CreateLink(0);
        await Assert.That(test.TrySendLarge(link, settled: true)).IsTrue();
        await Assert.That(test.Memory.Used).IsGreaterThan(OutboxTest.LargeLength - ConnectionOutbox.CountedBlockSize);
        if (isStarted)
        {
            test.Start();
            await test.Received.ReadAsync(AmqpDescriptor.Transfer);
        }

        test.Outbox.Discard(link);

        await Assert.That(test.Memory.Used).IsEqualTo(0);

        // Nothing of it is left in the count of the outbox.
        var next = test.CreateLink(1);
        await Assert.That(test.TrySendLarge(next)).IsEqualTo(!isStarted);
        test.Outbox.UpdateWindow(test.Session, clientNextIncomingId: isStarted ? 1u : 0u, clientIncomingWindow: 100);
        await Assert.That(test.TrySendLarge(next)).IsEqualTo(isStarted);
        await Assert.That(test.Outbox.IsAboveHighWaterMark).IsFalse();
    }

    private sealed class TestQueue(SessionWindow session, uint handle) : TransferQueue(session, handle)
    {
        public int Writable { get; private set; }

        public List<(uint Id, string Tag)> Started { get; } = [];

        protected internal override void OnDeliveryStarted(uint deliveryId, ReadOnlySpan<byte> deliveryTag, bool settled) =>
            Started.Add((deliveryId, Encoding.ASCII.GetString(deliveryTag)));

        protected internal override void OnWritable() => Writable++;
    }

    /// <summary>A stream that takes no data, or whose disposal waits, until the test releases it.</summary>
    private sealed class HeldStream : MemoryStream
    {
        private readonly TaskCompletionSource _held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _writes;

        public bool HoldsWrites { get; init; }

        public bool HoldsDispose { get; init; }

        /// <summary>Completes when a write or the disposal waits.</summary>
        public Task Held => _held.Task;

        public int Writes => Volatile.Read(ref _writes);

        public void Release() => _released.TrySetResult();

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _writes);
            if (HoldsWrites)
            {
                _held.TrySetResult();
                await _released.Task.WaitAsync(cancellationToken);
            }

            await base.WriteAsync(buffer, cancellationToken);
        }

        public override async ValueTask DisposeAsync()
        {
            if (HoldsDispose)
            {
                _held.TrySetResult();
                await _released.Task;
            }

            await base.DisposeAsync();
        }
    }

    [Test]
    public async Task What_the_read_loop_queues_is_written_on_its_thread_after_the_buffer()
    {
        var pipe = new Pipe();
        var test = new OutboxTest();
        test.Start(pipe.Writer);

        // Nothing here awaits, so all of it runs on one thread, and the writer has no other thread to run on.
        test.Outbox.BeginProcessing();
        test.Outbox.SendFlow(test.Session, link: null);
        test.Outbox.SendFlow(test.Session, link: null);
        var isWrittenEarly = pipe.Reader.TryRead(out _);
        test.Outbox.EndProcessing();
        var isWritten = pipe.Reader.TryRead(out _);

        await Assert.That(isWrittenEarly).IsFalse();
        await Assert.That(isWritten).IsTrue();
        await test.CompleteAsync();
    }

    [Test]
    public async Task What_another_thread_queues_does_not_wait_for_the_read_loop()
    {
        var test = new OutboxTest();
        test.Start();

        test.Outbox.BeginProcessing();
        var other = new Thread(() => test.Outbox.SendFlow(test.Session, link: null));
        other.Start();
        other.Join();
        var code = (await test.Received.ReadAsync()).Code;
        test.Outbox.EndProcessing();

        await Assert.That(code).IsEqualTo(AmqpDescriptor.Flow);
        await test.CompleteAsync();
    }

    [Test]
    public async Task The_writer_leaves_the_read_loop_when_there_is_always_more_to_write()
    {
        var test = new OutboxTest();
        using var output = new EndlessWriter(() => test.Outbox.SendFlow(test.Session, link: null));
        test.Start(output);

        // Without a limit, this never returns.
        test.Outbox.BeginProcessing();
        test.Outbox.SendFlow(test.Session, link: null);
        output.CountOnThisThread();
        test.Outbox.EndProcessing();
        var flushes = output.StopCounting();

        await Assert.That(flushes).IsEqualTo(2);
        output.Stop();
        await test.CompleteAsync();
    }

    /// <summary>Queues another frame during each flush, as other connections can, and drops what is written.</summary>
    private sealed class EndlessWriter(Action queueMore) : PipeWriter, IDisposable
    {
        private readonly PipeWriter _inner = Create(Stream.Null);
        private volatile bool _isStopped;
        private volatile int _countedThread;
        private int _flushes;

        public void CountOnThisThread() => _countedThread = Environment.CurrentManagedThreadId;

        public int StopCounting()
        {
            _countedThread = 0;
            return _flushes;
        }

        public void Stop() => _isStopped = true;

        public void Dispose() => _isStopped = true;

        public override ValueTask<FlushResult> FlushAsync(CancellationToken cancellationToken = default)
        {
            if (_countedThread == Environment.CurrentManagedThreadId)
            {
                _flushes++;
            }

            if (!_isStopped)
            {
                queueMore();
            }

            return _inner.FlushAsync(cancellationToken);
        }

        public override void Advance(int bytes) => _inner.Advance(bytes);

        public override Memory<byte> GetMemory(int sizeHint = 0) => _inner.GetMemory(sizeHint);

        public override Span<byte> GetSpan(int sizeHint = 0) => _inner.GetSpan(sizeHint);

        public override void CancelPendingFlush() => _inner.CancelPendingFlush();

        public override void Complete(Exception? exception = null) => _inner.Complete(exception);
    }

    private sealed class OutboxTest
    {
        public const int LargeLength = 2_000_000;

        private readonly Pipe _pipe = new();
        private int _wakes;

        public OutboxTest(uint maxFrameSize = 65_536, uint window = 5000)
        {
            Outbox = new ConnectionOutbox(new FakeTimeProvider(), Memory, () => Interlocked.Increment(ref _wakes), NullLogger.Instance, "c1");
            Outbox.SetMaxFrameSize(maxFrameSize);
            Session = new SessionWindow(channel: 0, nextIncomingId: 0, remoteIncomingWindow: window, new UnsettledTotal(new SharedConnectionMemory(new FakeMemoryBudget())));
            Received = new FrameStream(_pipe.Reader);
        }

        public FakeMemoryBudget Memory { get; } = new();

        public ConnectionOutbox Outbox { get; }

        public SessionWindow Session { get; }

        public FrameStream Received { get; }

        public Task<Exception?>? Writer { get; private set; }

        public int Wakes => Volatile.Read(ref _wakes);

        public TestQueue CreateLink(uint handle) => new(Session, handle);

        /// <summary>Queues a delivery that has the same text as its tag and its content.</summary>
        public bool TrySend(TransferQueue link, string text)
        {
            var bytes = Encoding.ASCII.GetBytes(text);
            return Outbox.TryEnqueue(link, new LinkTransfer { DeliveryTag = bytes.AsSpan(0, Math.Min(bytes.Length, 32)), Payload = bytes });
        }

        /// <summary>Queues a delivery whose content is in chunks.</summary>
        public bool TrySendLarge(TransferQueue link, bool settled = false) => Outbox.TryEnqueue(link, new LinkTransfer
        {
            Settled = settled,
            Rest = (ReadOnlySequenceSegment<byte>)ChunkedContent.Create([], LargeLength).Start.GetObject()!,
            RestLength = LargeLength,
        });

        public void Send(TransferQueue link, string text)
        {
            if (!TrySend(link, text))
            {
                throw new InvalidOperationException("The delivery was refused.");
            }
        }

        public void Start() => Start(_pipe.Writer);

        public void Start(PipeWriter output) => Writer = Outbox.RunWriterAsync(output);

        public async Task CompleteAsync()
        {
            Outbox.Complete();
            await Assert.That(await Writer!.WaitAsync(TimeSpan.FromSeconds(30))).IsNull();
        }

        public async Task<List<ulong>> ReadCodesAsync(int count)
        {
            var codes = new List<ulong>();
            while (codes.Count < count)
            {
                codes.Add((await Received.ReadAsync()).Code);
            }

            return codes;
        }

        public async Task<string> DescribeAsync(int count)
        {
            var frames = new List<string>();
            while (frames.Count < count)
            {
                var frame = await Received.ReadAsync();
                frames.Add(frame.Code == AmqpDescriptor.Detach
                    ? $"detach({AmqpDetach.Decode(frame.Body).Handle})"
                    : $"{frame.Transfer().Handle}:{frame.Transfer().Tag}");
            }

            return string.Join(' ', frames);
        }
    }
}

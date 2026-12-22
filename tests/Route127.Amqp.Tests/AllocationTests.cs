namespace Route127.Amqp.Tests;

public class AllocationTests
{
    [Test]
    public async Task Reading_and_writing_frames_of_the_hot_paths_does_not_allocate()
    {
        var buffer = new byte[512];
        byte[] tag = Guid.NewGuid().ToByteArray();
        RoundTrip(buffer, tag);

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 1000; i++)
        {
            RoundTrip(buffer, tag);
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0);
    }

    [Test]
    public async Task Writing_a_frame_to_a_buffer_writer_does_not_allocate()
    {
        var output = new System.Buffers.ArrayBufferWriter<byte>(4096);
        byte[] tag = Guid.NewGuid().ToByteArray();
        Write();

        var before = GC.GetAllocatedBytesForCurrentThread();
        for (var i = 0; i < 1000; i++)
        {
            Write();
        }

        var allocated = GC.GetAllocatedBytesForCurrentThread() - before;
        await Assert.That(allocated).IsEqualTo(0);

        void Write()
        {
            output.ResetWrittenCount();
            var writer = new AmqpWriter(output);
            new AmqpTransfer { Handle = 1, DeliveryTag = (ReadOnlySpan<byte>)tag }.WriteTo(ref writer);
            writer.Flush();
            writer.Dispose();
        }
    }

    private static void RoundTrip(byte[] buffer, byte[] tag)
    {
        Span<byte> state = stackalloc byte[64];
        var stateWriter = new AmqpWriter(state);
        new AmqpTransactionalState { TransactionId = tag, Outcome = AmqpAccepted.Encoded }.WriteTo(ref stateWriter);
        state = state[..(int)stateWriter.BytesWritten];

        scoped var writer = new AmqpWriter(buffer);
        new AmqpTransfer
        {
            Handle = 300,
            DeliveryId = 70000,
            DeliveryTag = (ReadOnlySpan<byte>)tag,
            MessageFormat = 0,
            Settled = false,
            State = state,
        }.WriteTo(ref writer);
        var transfer = AmqpTransfer.Decode(buffer.AsSpan(0, (int)writer.BytesWritten), out _);
        var transactional = AmqpTransactionalState.Decode(transfer.State);
        Check(transactional.TransactionId.SequenceEqual(tag) && transfer.DeliveryId == 70000);

        writer = new AmqpWriter(buffer);
        new AmqpFlow { NextIncomingId = 1, IncomingWindow = 5000, Handle = 2, DeliveryCount = 0, LinkCredit = 1000 }.WriteTo(ref writer);
        Check(AmqpFlow.Decode(buffer.AsSpan(0, (int)writer.BytesWritten)).LinkCredit == 1000);

        writer = new AmqpWriter(buffer);
        new AmqpDisposition { IsReceiver = true, First = 1, Last = 9, Settled = true, State = AmqpAccepted.Encoded }.WriteTo(ref writer);
        var disposition = AmqpDisposition.Decode(buffer.AsSpan(0, (int)writer.BytesWritten));
        Check(AmqpDescriptor.Peek(disposition.State).Code == AmqpDescriptor.Accepted);
    }

    private static void Check(bool condition)
    {
        if (!condition)
        {
            throw new InvalidOperationException("The round trip changed a value.");
        }
    }
}

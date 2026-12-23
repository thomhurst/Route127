namespace Route127.Amqp.Server.Tests;

public class FrameBufferTests
{
    [Test]
    public async Task Growing_tries_again_after_the_server_ran_out_of_memory()
    {
        var attempts = 0;
        var isOutOfMemory = false;
        var buffer = new FrameBuffer(size =>
        {
            attempts++;
            if (isOutOfMemory)
            {
                isOutOfMemory = false;
                throw new OutOfMemoryException();
            }

            return new byte[size];
        });
        var first = Enumerable.Repeat((byte)1, 512).ToArray();
        var second = Enumerable.Repeat((byte)2, 512).ToArray();
        buffer.AppendBytes(first);
        attempts = 0;
        isOutOfMemory = true;

        buffer.AppendBytes(second);

        await Assert.That(attempts).IsEqualTo(2);
        await Assert.That(buffer.Take().AsSpan().SequenceEqual([.. first, .. second])).IsTrue();
    }

    [Test]
    public async Task Keeps_its_content_when_it_cannot_grow()
    {
        var isOutOfMemory = false;
        var buffer = new FrameBuffer(size => isOutOfMemory ? throw new OutOfMemoryException() : new byte[size]);
        var content = Enumerable.Repeat((byte)1, 512).ToArray();
        buffer.AppendBytes(content);
        isOutOfMemory = true;

        await Assert.That(() => buffer.AppendBytes([2])).Throws<OutOfMemoryException>();
        await Assert.That(buffer.Take().AsSpan().SequenceEqual(content)).IsTrue();
    }
}

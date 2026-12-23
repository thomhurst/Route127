using System.Buffers;
using Route127.Buffers;

namespace Route127.Azure.Protocol.Tests;

public class ContentAllocatorTests
{
    [Test]
    public async Task Allocates_the_requested_length()
    {
        await Assert.That(ContentAllocator.Allocate(1000).Length).IsEqualTo(1000);
    }

    [Test]
    public async Task Rents_at_least_the_requested_length()
    {
        var array = ContentAllocator.Rent(1000);

        await Assert.That(array.Length).IsGreaterThanOrEqualTo(1000);
        ArrayPool<byte>.Shared.Return(array);
    }

    [Test]
    public async Task Tries_again_after_the_server_ran_out_of_memory()
    {
        var attempts = 0;

        var bytes = ContentAllocator.TryTwice(10, length => ++attempts == 1 ? throw new OutOfMemoryException() : new byte[length]);

        await Assert.That(bytes.Length).IsEqualTo(10);
        await Assert.That(attempts).IsEqualTo(2);
    }

    [Test]
    public async Task Gives_up_after_the_second_attempt()
    {
        var attempts = 0;

        await Assert.That(() => ContentAllocator.TryTwice(10, _ =>
        {
            attempts++;
            throw new OutOfMemoryException();
        })).Throws<OutOfMemoryException>();
        await Assert.That(attempts).IsEqualTo(2);
    }
}

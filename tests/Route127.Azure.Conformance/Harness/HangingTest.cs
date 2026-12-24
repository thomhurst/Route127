using Azure.Messaging.ServiceBus;
using Route127.Azure.Conformance.Harness;
using Route127.Tests.Shared;

// Every test without its own limit has this one, so that the run names a test that hangs, and ends. Shared/HangLimit.cs does the
// same for the unit tests, but also needs the code of the fuzz tests.
[assembly: Timeout(HangingTest.Limit)]

namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// For a test that shows that a call ends because of a cancellation or an answer, and not because the client stops waiting. Such
/// a test does not measure time, because a busy machine can make every call slow. Its client waits much longer than the test may
/// take, so a call that nothing ends fails the test.
/// </summary>
public static class HangingTest
{
    /// <summary>For <c>[Timeout]</c>, in milliseconds. A passing test never comes near it, also when every core is busy.</summary>
    public const int Limit = TestWait.DefaultTimeout;

    /// <summary>How long the client waits by itself. The SDK allows up to an hour.</summary>
    public static readonly TimeSpan ClientLimit = TimeSpan.FromMinutes(30);

    /// <summary>The default options of <see cref="Route127Session.CreateClient"/>, with <see cref="ClientLimit"/> for each try.</summary>
    public static ServiceBusClientOptions CreatePatientOptions() => new()
    {
        RetryOptions = new ServiceBusRetryOptions { TryTimeout = ClientLimit, MaxRetries = 3 },
    };
}

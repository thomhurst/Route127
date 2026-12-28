namespace Route127.Azure.Conformance.Harness;

/// <summary>
/// The broker with the option for the Premium tier. Its tests are not parallel with each other, with
/// <c>[NotInParallel(PremiumSession.Key)]</c>, because a few large messages use much of the memory of the server and the client.
/// </summary>
public sealed class PremiumSession : Route127Session
{
    public const string Key = "Premium";

    protected override bool IsPremium => true;
}

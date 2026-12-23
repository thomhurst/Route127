namespace Route127.Azure.Broker;

/// <summary>What becomes of a message whose lock ends without a settlement that removes it.</summary>
internal enum ReturnKind : byte
{
    /// <summary>It is ready or deferred again.</summary>
    Available,

    /// <summary>It is removed or dead-lettered, because its time is over.</summary>
    Expired,

    /// <summary>It is dead-lettered, because it failed too often.</summary>
    Exhausted,
}

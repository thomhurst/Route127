namespace Route127.Azure.Protocol;

/// <summary>Reads the address of a link.</summary>
internal static class LinkAddress
{
    private const string SchemeEnd = "://";

    /// <summary>
    /// Returns the path in an address, without a leading slash. The address can be a path or a whole URI, whose scheme, host
    /// and port are ignored.
    /// </summary>
    /// <remarks>
    /// .NET sends the path of a URI, with a leading slash and percent-encoding, and Python a whole URI. Java, JavaScript and Go
    /// send the bare name.
    /// https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Amqp/AmqpConnectionScope.cs#L887-L899
    /// https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/azure/servicebus/_servicebus_sender.py#L86-L87
    /// </remarks>
    public static string GetPath(string address)
    {
        var path = address.AsSpan();
        var schemeEnd = path.IndexOf(SchemeEnd, StringComparison.Ordinal);
        if (schemeEnd >= 0)
        {
            path = path[(schemeEnd + SchemeEnd.Length)..];
            var pathStart = path.IndexOf('/');
            path = pathStart < 0 ? default : path[pathStart..];
        }

        if (path.StartsWith('/'))
        {
            path = path[1..];
        }

        // Once, so that an encoded percent sign stays one.
        return Uri.UnescapeDataString(path.ToString());
    }
}

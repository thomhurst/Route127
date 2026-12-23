using System.Net;

namespace Route127.Azure.Conformance.Harness;

internal static class ConnectionStrings
{
    /// <summary>Returns the connection string of Microsoft's emulator, with another host and port.</summary>
    public static string For(DnsEndPoint endPoint) =>
        $"Endpoint=sb://{endPoint.Host}:{endPoint.Port};"
        + "SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;";
}

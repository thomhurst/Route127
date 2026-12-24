using System.Net.Security;
using System.Security.Authentication;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.AspNetCore.Server.Kestrel.Https;

namespace Route127.Azure.Tls;

/// <summary>Adds TLS to a Kestrel endpoint.</summary>
internal static class TlsListener
{
    /// <summary>How long a handshake can take, unless the server has another limit. The same as the default of Kestrel.</summary>
    public static readonly TimeSpan DefaultHandshakeLimit = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Expects a TLS handshake at the start of each connection, and passes the decrypted connection on. Kestrel closes
    /// connections without one, and logs them at debug level.
    /// </summary>
    /// <remarks>
    /// This overload, because the one with <see cref="HttpsConnectionAdapterOptions"/> can download missing intermediates when
    /// the server starts. Neither needs <c>UseKestrelHttpsConfiguration</c>, which is for certificates from configuration files:
    /// https://github.com/dotnet/aspnetcore/blob/v11.0.1/src/Servers/Kestrel/Core/src/ListenOptionsHttpsExtensions.cs
    /// </remarks>
    /// <param name="listener">The endpoint.</param>
    /// <param name="certificate">The certificate. The caller disposes it, after the server has stopped.</param>
    /// <param name="handshakeLimit">How long the handshake can take. Kestrel then closes the connection.</param>
    public static void UseRoute127Tls(this ListenOptions listener, ServerCertificate certificate, TimeSpan handshakeLimit)
    {
        var context = certificate.CreateContext();
        listener.UseHttps(new TlsHandshakeCallbackOptions
        {
            HandshakeTimeout = handshakeLimit,
            OnConnection = _ => ValueTask.FromResult(new SslServerAuthenticationOptions
            {
                ServerCertificateContext = context,
                EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
                // WebSockets and the management API need nothing newer. AMQP clients name no protocol, which is also accepted.
                // Kestrel adds its own list when this is null, so leaving it out would not accept more clients.
                ApplicationProtocols = [SslApplicationProtocol.Http11],
            }),
        });
    }
}

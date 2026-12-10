using System;
using System.IO;
using System.Net.Security;
using System.Security.Authentication;
using System.Security.Cryptography.X509Certificates;
using System.Threading.Tasks;

namespace LightningQueues.Net.Security;

public class TlsStreamSecurity(Func<Uri, Stream, Task<Stream>> streamSecurity) : IStreamSecurity
{
    public async ValueTask<Stream> Apply(Uri endpoint, Stream stream)
    {
        return await streamSecurity(endpoint, stream).ConfigureAwait(false);
    }

    /// <summary>
    /// Creates a client-side TLS stream security handler using OS-default modern TLS protocols (TLS 1.2/1.3).
    /// </summary>
    public static TlsStreamSecurity CreateClient(
        RemoteCertificateValidationCallback? serverCertificateValidation = null,
        SslProtocols enabledSslProtocols = SslProtocols.None,
        X509CertificateCollection? clientCertificates = null,
        bool checkCertificateRevocation = false)
    {
        return new TlsStreamSecurity(async (uri, stream) =>
        {
            var sslStream = new SslStream(stream, leaveInnerStreamOpen: true, serverCertificateValidation);
            await sslStream.AuthenticateAsClientAsync(new SslClientAuthenticationOptions
            {
                TargetHost = uri.Host,
                EnabledSslProtocols = enabledSslProtocols,
                ClientCertificates = clientCertificates,
                CertificateRevocationCheckMode = checkCertificateRevocation
                    ? X509RevocationMode.Online
                    : X509RevocationMode.NoCheck
            }).ConfigureAwait(false);
            return sslStream;
        });
    }

    /// <summary>
    /// Creates a server-side TLS stream security handler using OS-default modern TLS protocols (TLS 1.2/1.3).
    /// </summary>
    public static TlsStreamSecurity CreateServer(
        X509Certificate2 serverCertificate,
        bool clientCertificateRequired = false,
        bool checkCertificateRevocation = false,
        SslProtocols enabledSslProtocols = SslProtocols.None,
        RemoteCertificateValidationCallback? clientCertificateValidation = null)
    {
        ArgumentNullException.ThrowIfNull(serverCertificate);
        return new TlsStreamSecurity(async (_, stream) =>
        {
            var sslStream = new SslStream(stream, leaveInnerStreamOpen: false, clientCertificateValidation);
            await sslStream.AuthenticateAsServerAsync(new SslServerAuthenticationOptions
            {
                ServerCertificate = serverCertificate,
                ClientCertificateRequired = clientCertificateRequired,
                EnabledSslProtocols = enabledSslProtocols,
                CertificateRevocationCheckMode = checkCertificateRevocation
                    ? X509RevocationMode.Online
                    : X509RevocationMode.NoCheck
            }).ConfigureAwait(false);
            return sslStream;
        });
    }
}
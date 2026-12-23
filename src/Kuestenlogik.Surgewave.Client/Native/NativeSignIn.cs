using System.Security.Cryptography;
using System.Text;
using Kuestenlogik.Surgewave.Client.Native.Commands;
using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Core.Security;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Security;
using Kuestenlogik.Surgewave.Transport;

namespace Kuestenlogik.Surgewave.Client.Native;

/// <summary>Signs a connection of the native protocol in, before its first request.</summary>
internal static class NativeSignIn
{
    /// <exception cref="BrokerAuthenticationException">The broker did not take the user, or is not who it should be.</exception>
    public static async Task SignInAsync(ISurgewaveTransport transport, SaslOptions user, CancellationToken cancellationToken)
    {
        switch (user.Mechanism)
        {
            case SaslMechanism.Plain:
                await SayAsync("PLAIN", Encoding.UTF8.GetBytes($"\0{user.Username}\0{user.Password}")).ConfigureAwait(false);
                break;

            case SaslMechanism.ScramSha256 or SaslMechanism.ScramSha512:
                var mechanism = user.Mechanism == SaslMechanism.ScramSha256 ? "SCRAM-SHA-256" : "SCRAM-SHA-512";
                var scram = new ScramClient(mechanism, user.Username, user.Password);
                var challenge = await SayAsync(mechanism, scram.First()).ConfigureAwait(false);
                try
                {
                    var proof = await SayAsync(mechanism, scram.Final(challenge)).ConfigureAwait(false);
                    scram.Verify(proof);
                }
                catch (Exception ex) when (ex is CryptographicException or FormatException)
                {
                    throw new BrokerAuthenticationException($"Could not sign in as '{user.Username}': {ex.Message}", ex);
                }
                break;

            default:
                throw new NotSupportedException($"The native protocol signs in with PLAIN and SCRAM, not with {user.Mechanism}");
        }

        async Task<byte[]> SayAsync(string mechanism, byte[] message)
        {
            var (header, payload) = await transport.SendRequestAsync(
                SurgewaveOpCode.Authenticate, new AuthenticatePayload(mechanism, message).ToArray(), compress: false, cancellationToken)
                .ConfigureAwait(false);
            if (header.ErrorCode == SurgewaveErrorCode.None)
                return AuthenticatePayload.ReadAnswer(payload.Span).Message;

            var reason = CommandExecutor.BrokerMessage(header, payload.Span) ?? header.ErrorCode.ToString();
            // An older broker does not know the request. It signs clients in over the Kafka protocol only.
            throw header.ErrorCode is SurgewaveErrorCode.AuthenticationFailed or SurgewaveErrorCode.SecurityDisabled
                ? new BrokerAuthenticationException($"Could not sign in as '{user.Username}' with {mechanism}: {reason}")
                : new SurgewaveProtocolException(header.ErrorCode, SurgewaveOpCode.Authenticate, reason);
        }
    }
}

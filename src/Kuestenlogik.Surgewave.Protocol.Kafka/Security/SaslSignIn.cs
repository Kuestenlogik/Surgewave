using Kuestenlogik.Surgewave.Broker.Security;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>Signs the clients of the broker's other protocols in, with the users and mechanisms of Kafka's.</summary>
internal sealed class SaslSignIn(SaslAuthenticator authenticator) : ISaslSignIn
{
    public IReadOnlyCollection<string> Mechanisms => authenticator.EnabledMechanisms;

    public ISaslExchange? Begin(string mechanism)
        => authenticator.IsMechanismSupported(mechanism) ? new Exchange(authenticator, mechanism) : null;

    private sealed class Exchange(SaslAuthenticator authenticator, string mechanism) : ISaslExchange
    {
        private readonly ScramSession _session = new();

        public SaslStep Next(ReadOnlyMemory<byte> fromClient)
        {
            var result = authenticator.IsMultiStepMechanism(mechanism)
                ? authenticator.AuthenticateScram(mechanism, fromClient.ToArray(), _session)
                : authenticator.Authenticate(mechanism, fromClient.ToArray());
            return result switch
            {
                { IsComplete: false } => new SaslStep(result.ResponseData),
                { IsSuccess: true } => new SaslStep(result.ResponseData, User: result.Username),
                _ => new SaslStep(default, Refusal: result.ErrorMessage ?? "Authentication failed"),
            };
        }
    }
}

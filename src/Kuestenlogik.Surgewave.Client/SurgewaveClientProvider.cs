using System.Reflection;
using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Client.Security;

namespace Kuestenlogik.Surgewave.Client;

/// <summary>
/// The clients this package has: the native one, and the Kafka one of <c>Kuestenlogik.Surgewave.Client.Kafka</c>.
/// <see cref="SurgewaveClientBuilder"/> finds this type by its name.
/// </summary>
public sealed class SurgewaveClientProvider : ISurgewaveClientProvider
{
    /// <inheritdoc />
    public async Task<ISurgewaveClient> ConnectAsync(SurgewaveClientSettings settings, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(settings);

        var protocol = settings.Protocol;

        if (protocol == ProtocolType.Auto)
        {
            // Native-first: probe the Surgewave native protocol and, if it
            // connects, reuse that connection (no second connect). The native
            // protocol has no TLS yet (see CreateNativeClient) and does not sign in with
            // OAUTHBEARER, so such an Auto build skips the probe and uses Kafka directly.
            // Anything else falls back to Kafka.
            if (settings.Ssl is null && settings.Sasl is not { Mechanism: SaslMechanism.OAuthBearer })
            {
                var native = await TryConnectNativeAsync(settings, cancellationToken);
                if (native is not null)
                    return native;
            }
            protocol = ProtocolType.Kafka;
        }

        ISurgewaveClient client = protocol switch
        {
            ProtocolType.SurgewaveNative => CreateNativeClient(settings),
            ProtocolType.Kafka => CreateKafkaClient(settings),
            _ => throw new InvalidOperationException($"Unknown protocol: {protocol}")
        };

        await client.ConnectAsync(cancellationToken);
        return client;
    }

    // #59: the Kafka wire client (KafkaClient/KafkaConsumer/KafkaProducer/KafkaTransport)
    // lives in the optional Kuestenlogik.Surgewave.Client.Kafka assembly so native-only
    // consumers — the broker, stream/connect apps — never drag the Kafka protocol, and
    // thus Protocol.Kafka, into their binary. It is resolved lazily by reflection: present
    // ⇒ works exactly as before; absent ⇒ a clear, actionable error. Client construction
    // is a cold path, so the one-time reflection cost is irrelevant.
    private static Func<string, string?, SslOptions?, SaslOptions?, ISurgewaveClient>? _kafkaClientFactory;

    private static ISurgewaveClient CreateKafkaClient(SurgewaveClientSettings settings)
        => (_kafkaClientFactory ??= ResolveKafkaClientFactory())(settings.BootstrapServers, settings.ClientId, settings.Ssl, settings.Sasl);

    private static Func<string, string?, SslOptions?, SaslOptions?, ISurgewaveClient> ResolveKafkaClientFactory()
    {
        var type = Type.GetType("Kuestenlogik.Surgewave.Client.Kafka.KafkaClient, Kuestenlogik.Surgewave.Client.Kafka")
            ?? throw new InvalidOperationException(
                "The Kafka wire protocol requires the 'Kuestenlogik.Surgewave.Client.Kafka' package. " +
                "Add a reference to it, or select the native protocol with UseSurgewaveProtocol().");
        var ctor = type.GetConstructor(
            BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public,
            binder: null,
            [typeof(string), typeof(string), typeof(SslOptions), typeof(SaslOptions)],
            modifiers: null)
            ?? throw new InvalidOperationException(
                "Incompatible 'Kuestenlogik.Surgewave.Client.Kafka': expected KafkaClient(string, string?, SslOptions?, SaslOptions?).");
        return (bs, cid, ssl, sasl) => (ISurgewaveClient)ctor.Invoke([bs, cid, ssl, sasl]);
    }

    private static SurgewaveClient CreateNativeClient(SurgewaveClientSettings settings)
    {
        // Surgewave-native TLS isn't wired yet — bail loudly so the caller gets a clear
        // error instead of a silent connection in clear text.
        if (settings.Ssl is not null)
            throw new NotSupportedException(
                "TLS for the Surgewave-native protocol is not implemented yet. Use UseKafkaProtocol() for TLS-secured connections.");
        return new SurgewaveClient(settings.BootstrapServers, settings.ClientId, settings.Transport, settings.ConnectTimeout, settings.Sasl);
    }

    /// <summary>
    /// Probe the Surgewave native protocol and return the CONNECTED client for
    /// reuse, or <c>null</c> if something else answers there (the caller then falls
    /// back to Kafka). A broker that takes a connection and says nothing is given
    /// <see cref="DetectionTimeout"/>. Where nothing listens there is nothing to tell the
    /// protocol from, and the client waits for the broker as it does with a protocol
    /// that was chosen. The probe client is the same one Auto would return, so a
    /// successful probe avoids a second connect.
    /// </summary>
    /// <exception cref="BrokerUnreachableException">Nothing listened within the connect timeout.</exception>
    // CA2000: on success the connected client is RETURNED and owned by the caller
    // (same "caller owns the result" pattern as BuildAsync); every failure
    // path below disposes the probe. The analyzer can't prove the ownership
    // transfer through the try/catch, so suppress it here.
#pragma warning disable CA2000
    private static readonly TimeSpan DetectionTimeout = TimeSpan.FromSeconds(5);

    private static async Task<ISurgewaveClient?> TryConnectNativeAsync(SurgewaveClientSettings settings, CancellationToken cancellationToken)
    {
        var client = new SurgewaveClient(settings.BootstrapServers, settings.ClientId, settings.Transport, settings.ConnectTimeout, settings.Sasl);
        try
        {
            await client.DetectAsync(DetectionTimeout, cancellationToken);
            return client; // caller owns the connected client
        }
        catch (BrokerUnreachableException ex) when (!ex.SomethingAnswered)
        {
            await client.DisposeAsync();
            throw;
        }
        catch (BrokerAuthenticationException)
        {
            // It speaks the native protocol and knows its users: the Kafka protocol has the same ones.
            await client.DisposeAsync();
            throw;
        }
        catch when (!cancellationToken.IsCancellationRequested)
        {
            // A failed / timed-out native probe just means "fall back to Kafka".
            await client.DisposeAsync();
            return null;
        }
        catch
        {
            // Real caller cancellation: dispose the probe and propagate.
            await client.DisposeAsync();
            throw;
        }
    }
#pragma warning restore CA2000
}

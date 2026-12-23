using Kuestenlogik.Surgewave.Control.Models.TrustStore;

namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>
/// Thin HTTP client over the Broker's <c>/api/plugins/trusted-keys</c>
/// surface. Operations target the file-system trust store of
/// <c>BuiltinEcdsaSigner</c>, not the marketplace's publisher trust store.
/// </summary>
public interface ITrustStoreApiClient
{
    /// <summary>Whether signatures are checked, and the keys that are trusted.</summary>
    Task<TrustStoreStatus> GetStatusAsync(CancellationToken ct = default);

    /// <summary>Trusts a public key in PEM form.</summary>
    Task<TrustedKeyInfo> UploadAsync(string keyName, Stream pemContent, CancellationToken ct = default);

    /// <summary>Stops trusting a key.</summary>
    Task DeleteAsync(string keyName, CancellationToken ct = default);

    /// <summary>Makes a key pair and trusts its public key.</summary>
    Task<GeneratedKeyPair> GenerateAsync(string keyName, CancellationToken ct = default);
}

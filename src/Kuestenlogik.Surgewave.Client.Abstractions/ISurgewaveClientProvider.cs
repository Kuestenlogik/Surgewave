namespace Kuestenlogik.Surgewave.Client.Abstractions;

/// <summary>
/// Makes the clients a <see cref="SurgewaveClientBuilder"/> describes. The package <c>Kuestenlogik.Surgewave.Client</c> has it,
/// and the builder finds it there; an application with a client of its own sets
/// <see cref="SurgewaveClientBuilder.Provider"/> (#115).
/// </summary>
public interface ISurgewaveClientProvider
{
    /// <summary>Makes a client and connects it.</summary>
    Task<ISurgewaveClient> ConnectAsync(SurgewaveClientSettings settings, CancellationToken cancellationToken);
}

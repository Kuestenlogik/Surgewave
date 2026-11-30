using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// The credentials SASL/PLAIN is checked against.
/// </summary>
/// <remarks>
/// An unknown user is refused after the same work as a wrong password — the password hashed and compared — and not
/// at once, which told a caller by the time it took which user names exist. What is held here is the answer; the
/// time is not measured.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class CredentialStoreTests
{
    [Fact]
    public void OnlyAKnownUserWithItsPasswordIsAccepted()
    {
        var store = new CredentialStore();
        store.AddUser("alice", "s3cret");

        Assert.True(store.ValidateCredentials("alice", "s3cret"));
        Assert.False(store.ValidateCredentials("alice", "wrong"));
        Assert.False(store.ValidateCredentials("nobody", "s3cret"));
        Assert.False(store.ValidateCredentials("nobody", string.Empty));
    }
}

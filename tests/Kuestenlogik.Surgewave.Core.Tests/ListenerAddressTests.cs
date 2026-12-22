using System.Net;
using Kuestenlogik.Surgewave.Core.Configuration;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests;

/// <summary>The address the client listener binds, and with it every adapter that has none of its own (#293).</summary>
public sealed class ListenerAddressTests
{
    [Theory]
    [InlineData(null, "localhost", false, "127.0.0.1")]
    [InlineData("", "10.1.2.3", true, "10.1.2.3")]
    [InlineData("10.1.2.3", "broker.example", true, "10.1.2.3")]
    public void TheBindAddressGoesBeforeTheHost(string? bindAddress, string host, bool dualMode, string expected) =>
        Assert.Equal(IPAddress.Parse(expected), ListenerAddress.Resolve(bindAddress, host, dualMode));

    // Every interface of both address families; not named here, where a test's listener is never to bind it (#285).
    [Fact]
    public void LocalhostWithDualModeIsNotLoopbackAlone() =>
        Assert.Equal(new byte[16], ListenerAddress.Resolve(null, "localhost", dualMode: true).GetAddressBytes());
}

using Kuestenlogik.Surgewave.Api.Grpc.Mapping;
using Kuestenlogik.Surgewave.Protocol.Native;
using Xunit;

namespace Kuestenlogik.Surgewave.Api.Grpc.Tests;

/// <summary>The native protocol and the gRPC API number the same errors differently (#145).</summary>
public sealed class NativeErrorCodesTests
{
    [Fact]
    public void AnErrorThatBothNameKeepsItsName()
    {
        foreach (var error in Enum.GetValues<SurgewaveErrorCode>())
        {
            if (Enum.TryParse<ErrorCode>(error.ToString(), out var same))
                Assert.Equal(same, error.ToGrpc());
        }
    }

    [Fact]
    public void AnErrorWithoutACodeOfItsOwnIsNamedInTheMessage()
    {
        var status = SurgewaveErrorCode.NotEnoughReplicas.ToStatus();

        Assert.Equal(ErrorCode.Unknown, status.ErrorCode);
        Assert.Equal("NotEnoughReplicas", status.ErrorMessage);
        Assert.Equal("", SurgewaveErrorCode.None.ToStatus().ErrorMessage);
    }
}

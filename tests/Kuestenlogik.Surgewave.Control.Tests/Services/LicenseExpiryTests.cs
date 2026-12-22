using Kuestenlogik.Surgewave.Control.Services;

namespace Kuestenlogik.Surgewave.Control.Tests.Services;

public sealed class LicenseExpiryTests
{
    private static readonly DateTimeOffset s_now = new(2027, 3, 1, 12, 0, 0, TimeSpan.Zero);

    [Theory]
    [InlineData(-1, "2027-03-01 (expired)")]
    [InlineData(0, "2027-03-01 (in 0d)")]
    [InlineData(48, "2027-03-03 (in 2d)")]
    [InlineData((24 * 30) - 1, "2027-03-31 (in 29d)")]
    [InlineData(24 * 30, "2027-03-31")]
    public void TheDaysAreCountedOnceThereAreFewOfThem(int hoursLeft, string expected)
        => Assert.Equal(expected, LicenseExpiry.Display(s_now.AddHours(hoursLeft), s_now));

    [Fact]
    public void ALicenceWithoutAnEndHasNoDate()
        => Assert.Equal("—", LicenseExpiry.Display(null, s_now));
}

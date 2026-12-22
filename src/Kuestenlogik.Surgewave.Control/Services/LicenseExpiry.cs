using System.Globalization;

namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>How the License page words the day a licence ends.</summary>
public static class LicenseExpiry
{
    private const int DaysAnnounced = 30;

    /// <summary>The date, with a word on it once it has passed or is less than 30 days away.</summary>
    public static string Display(DateTimeOffset? expiresAt, DateTimeOffset now)
    {
        if (expiresAt is not { } end)
            return "—";

        var date = end.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        var days = (end - now).TotalDays;
        return days switch
        {
            < 0 => $"{date} (expired)",
            < DaysAnnounced => $"{date} (in {(int)days}d)",
            _ => date,
        };
    }
}

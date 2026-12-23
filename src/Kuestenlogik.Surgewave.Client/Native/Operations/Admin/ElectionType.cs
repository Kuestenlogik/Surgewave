namespace Kuestenlogik.Surgewave.Client.Native.Operations.Admin;

/// <summary>
/// Election type.
/// </summary>
public enum ElectionType : byte
{
    /// <summary>The first replica of the assignment becomes the leader, if it is in sync.</summary>
    Preferred = 0,

    /// <summary>A replica that is not in sync may become the leader, at the price of lost records.</summary>
    Unclean = 1
}

namespace Kuestenlogik.Surgewave.Broker.Native.Coordination;

/// <summary>What a member is given.</summary>
public record MemberAssignment(string MemberId, byte[] Assignment);

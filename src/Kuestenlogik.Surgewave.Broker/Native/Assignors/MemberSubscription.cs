namespace Kuestenlogik.Surgewave.Broker.Native.Assignors;

/// <summary>
/// Member subscription metadata
/// </summary>
/// <param name="MemberId">The member.</param>
/// <param name="Topics">What it subscribes to.</param>
/// <param name="UserData">Its previous assignment, for the assignors that keep it.</param>
/// <param name="Rack">Where it runs, <c>client.rack</c> at a Kafka client; null if it does not say.</param>
public record MemberSubscription(string MemberId, List<string> Topics, byte[] UserData, string? Rack = null);

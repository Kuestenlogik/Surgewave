namespace Kuestenlogik.Surgewave.Testing;

/// <summary>
/// Constants for test category traits to enable filtering tests by type.
/// Usage: [Trait("Category", TestCategories.Unit)]
/// Run specific categories: dotnet test --filter "Category=Unit"
/// </summary>
public static class TestCategories
{
    /// <summary>Tests of one unit, without a broker or a network.</summary>
    public const string Unit = "Unit";

    /// <summary>Tests that run several parts together, usually against a real broker.</summary>
    public const string Integration = "Integration";

    /// <summary>Tests that measure throughput, latency or allocations.</summary>
    public const string Performance = "Performance";

    /// <summary>Tests that compare the behaviour with Apache Kafka or one of its clients.</summary>
    public const string Compatibility = "Compatibility";

    /// <summary>Tests that take too long for the inner loop.</summary>
    public const string Slow = "Slow";

    /// <summary>
    /// On-demand diagnostic tests — never run in CI. Use to capture wire traces or
    /// reproduce environment-sensitive bugs without affecting the green-test bar.
    /// </summary>
    public const string Diagnostic = "Diagnostic";
}

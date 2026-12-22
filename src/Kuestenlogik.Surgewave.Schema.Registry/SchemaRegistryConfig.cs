namespace Kuestenlogik.Surgewave.Schema.Registry;

/// <summary>
/// Configuration for the Schema Registry.
/// </summary>
public sealed class SchemaRegistryConfig
{
    /// <summary>
    /// The directory of the schemas. An empty one keeps them in memory only.
    /// </summary>
    public string DataPath { get; init; } = "./data/schemas";

    /// <summary>
    /// The global compatibility mode until one is set through the API.
    /// </summary>
    public CompatibilityMode DefaultCompatibility { get; init; } = CompatibilityMode.Backward;
}

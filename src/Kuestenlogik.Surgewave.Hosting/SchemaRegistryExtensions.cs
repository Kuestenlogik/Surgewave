using Kuestenlogik.Surgewave.Schema.Registry;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Kuestenlogik.Surgewave.Hosting;

/// <summary>
/// Extension methods for adding Surgewave Schema Registry to an application. They register what
/// <see cref="SchemaRegistryRestApi.AddSurgewaveSchemaRegistry"/> registers; <c>app.MapSurgewaveSchemaRegistry()</c> then serves
/// its API. The handlers of the schema formats come from their own packages (<c>AddAvroSchemaHandler()</c> and so on).
/// </summary>
public static class SchemaRegistryExtensions
{
    /// <summary>
    /// Adds Surgewave Schema Registry with default configuration.
    /// Configuration is read from "Surgewave:SchemaRegistry" section.
    /// </summary>
    public static IHostApplicationBuilder AddSurgewaveSchemaRegistry(this IHostApplicationBuilder builder)
    {
        return builder.AddSurgewaveSchemaRegistry("Surgewave:SchemaRegistry");
    }

    /// <summary>
    /// Adds Surgewave Schema Registry with configuration from a named section.
    /// </summary>
    public static IHostApplicationBuilder AddSurgewaveSchemaRegistry(
        this IHostApplicationBuilder builder,
        string configurationSectionName)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrEmpty(configurationSectionName);

        return builder.AddSurgewaveSchemaRegistry(
            options => builder.Configuration.GetSection(configurationSectionName).Bind(options));
    }

    /// <summary>
    /// Adds Surgewave Schema Registry with configuration action.
    /// </summary>
    public static IHostApplicationBuilder AddSurgewaveSchemaRegistry(
        this IHostApplicationBuilder builder,
        Action<SchemaRegistryOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(configure);

        if (builder.Services.Any(service => service.ServiceType == typeof(ISchemaStore)))
            return builder;

        var options = new SchemaRegistryOptions();
        configure(options);
        builder.Services.AddSurgewaveSchemaRegistry(options.ToConfig());

        return builder;
    }
}

/// <summary>
/// Schema Registry configuration options.
/// </summary>
public sealed class SchemaRegistryOptions
{
    /// <summary>
    /// Default compatibility mode for schemas.
    /// Options: "None", "Backward", "BackwardTransitive", "Forward", "ForwardTransitive", "Full", "FullTransitive".
    /// Default: "Backward".
    /// </summary>
    public string CompatibilityMode { get; set; } = "Backward";

    /// <summary>
    /// Storage backend: "Memory" or "File".
    /// Default: "Memory".
    /// </summary>
    public string Storage { get; set; } = "Memory";

    /// <summary>
    /// Data directory for file-based storage. Default: "./data/schemas".
    /// </summary>
    public string? DataDirectory { get; set; }

    internal SchemaRegistryConfig ToConfig()
    {
        if (!Enum.TryParse<CompatibilityMode>(CompatibilityMode, ignoreCase: true, out var compatibility))
            throw new InvalidOperationException($"Unknown compatibility mode '{CompatibilityMode}' for the schema registry.");

        var config = new SchemaRegistryConfig { DefaultCompatibility = compatibility };
        return Storage.ToUpperInvariant() switch
        {
            // A directory alone has always meant files.
            "MEMORY" when string.IsNullOrEmpty(DataDirectory) => new SchemaRegistryConfig { DataPath = "", DefaultCompatibility = compatibility },
            "MEMORY" or "FILE" when !string.IsNullOrEmpty(DataDirectory) => new SchemaRegistryConfig { DataPath = DataDirectory, DefaultCompatibility = compatibility },
            "FILE" => config,
            _ => throw new InvalidOperationException($"Unknown storage '{Storage}' for the schema registry: it is Memory or File."),
        };
    }
}

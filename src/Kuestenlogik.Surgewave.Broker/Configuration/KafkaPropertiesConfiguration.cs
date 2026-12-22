using System.ComponentModel.DataAnnotations;
using Kuestenlogik.Surgewave.Core.Configuration;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Configuration.Json;
using Microsoft.Extensions.Configuration.Memory;

namespace Kuestenlogik.Surgewave.Broker.Configuration;

/// <summary>
/// Kafka properties as a source of the configuration (#70), for a broker that takes over a <c>server.properties</c>.
/// Off unless one of the two settings is there: <c>Surgewave:Kafka:PropertiesFile</c> names a file, and
/// <c>Surgewave:Kafka:Properties</c> holds single ones, which win over the file.
/// </summary>
public static class KafkaPropertiesConfiguration
{
    /// <summary>The setting that names the file.</summary>
    public const string FileSetting = "Surgewave:Kafka:PropertiesFile";

    /// <summary>The section with single properties.</summary>
    public const string PropertiesSection = "Surgewave:Kafka:Properties";

    /// <summary>
    /// Adds what the Kafka properties stand for, over the JSON files and under the environment and the command line.
    /// Returns the translation, or <c>null</c> without any properties.
    /// </summary>
    /// <exception cref="ValidationException">The file is missing, or a property cannot be expressed.</exception>
    public static KafkaPropertiesTranslation? AddKafkaProperties(this ConfigurationManager configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);

        var properties = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var file = configuration[FileSetting];
        if (!string.IsNullOrWhiteSpace(file))
        {
            var path = Path.GetFullPath(file);
            if (!File.Exists(path))
                throw new ValidationException($"{FileSetting} names '{path}', which does not exist");
            using var reader = File.OpenText(path);
            foreach (var (name, value) in KafkaProperties.Parse(reader))
                properties[name] = value;
        }

        // A property's name has dots and no colon, so each one is a single key below the section.
        foreach (var property in configuration.GetSection(PropertiesSection).GetChildren())
        {
            if (property.Value is { } value)
                properties[property.Key] = value;
        }

        if (properties.Count == 0)
            return null;

        var translation = KafkaProperties.Translate(properties);
        if (translation.Errors.Count > 0)
            throw new ValidationException($"The Kafka properties cannot be taken over:{Environment.NewLine}- {string.Join($"{Environment.NewLine}- ", translation.Errors)}");

        IConfigurationBuilder builder = configuration;
        var lastFile = builder.Sources.Select((source, index) => (source, index)).LastOrDefault(s => s.source is JsonConfigurationSource, (null!, -1)).index;
        builder.Sources.Insert(lastFile + 1, new MemoryConfigurationSource
        {
            InitialData = translation.Settings.Select(s => KeyValuePair.Create($"{BrokerConfig.SectionName}:{s.Key}", (string?)s.Value)),
        });
        return translation;
    }
}

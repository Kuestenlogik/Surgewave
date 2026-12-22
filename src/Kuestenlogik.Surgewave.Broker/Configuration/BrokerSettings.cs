using System.ComponentModel;
using System.ComponentModel.DataAnnotations;
using System.Globalization;
using System.Reflection;

namespace Kuestenlogik.Surgewave.Broker.Configuration;

/// <summary>
/// Reads and writes one setting of a <see cref="BrokerConfig"/> by the path it has in the configuration below the
/// <c>Surgewave</c> section: <c>DefaultNumPartitions</c>, <c>Quotas:ProducerBytesPerSecond</c>.
/// </summary>
internal static class BrokerSettings
{
    /// <summary>The setting's value as the configuration would write it; <c>null</c> where there is no such setting or it is unset.</summary>
    public static string? Read(BrokerConfig config, string path)
        => Find(config, path) is var (owner, property) ? property.GetValue(owner) switch
        {
            null => null,
            bool flag => flag ? "true" : "false",
            var value => Convert.ToString(value, CultureInfo.InvariantCulture),
        } : null;

    /// <summary>Sets a value <see cref="Problem"/> has nothing to say about.</summary>
    public static void Write(BrokerConfig config, string path, string value)
    {
        if (Find(config, path) is var (owner, property))
            property.SetValue(owner, TypeDescriptor.GetConverter(property.PropertyType).ConvertFromInvariantString(value));
    }

    /// <summary>What is wrong with a value for the setting: its type or the range the setting declares.</summary>
    public static string? Problem(BrokerConfig config, string path, string value)
    {
        if (Find(config, path) is not var (owner, property))
            return null;

        object? converted;
        try
        {
            converted = TypeDescriptor.GetConverter(property.PropertyType).ConvertFromInvariantString(value);
        }
        catch (Exception error) when (error is FormatException or ArgumentException or OverflowException)
        {
            return $"'{value}' is no {property.PropertyType.Name}";
        }

        var results = new List<ValidationResult>();
        return Validator.TryValidateProperty(converted, new ValidationContext(owner) { MemberName = property.Name }, results)
            ? null
            : results[0].ErrorMessage;
    }

    private static (object Owner, PropertyInfo Property)? Find(BrokerConfig config, string path)
    {
        object? owner = config;
        PropertyInfo? property = null;
        foreach (var name in path.Split(':'))
        {
            if (property is not null)
                owner = property.GetValue(owner);
            property = owner?.GetType().GetProperty(name, BindingFlags.Instance | BindingFlags.Public | BindingFlags.IgnoreCase);
            if (property is null)
                return null;
        }

        return property is { CanWrite: true } && (property.PropertyType.IsValueType || property.PropertyType == typeof(string)) ? (owner!, property) : null;
    }
}

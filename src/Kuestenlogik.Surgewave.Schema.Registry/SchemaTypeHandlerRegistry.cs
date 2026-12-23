using System.Collections.Frozen;

namespace Kuestenlogik.Surgewave.Schema.Registry;

/// <summary>
/// Default implementation of ISchemaTypeHandlerRegistry that collects handlers from DI.
/// </summary>
public sealed class SchemaTypeHandlerRegistry : ISchemaTypeHandlerRegistry
{
    private readonly FrozenDictionary<string, ISchemaTypeHandler> _handlers;

    /// <summary>Creates a registry of the given handlers.</summary>
    public SchemaTypeHandlerRegistry(IEnumerable<ISchemaTypeHandler> handlers)
    {
        _handlers = handlers.ToFrozenDictionary(h => h.TypeName.ToUpperInvariant(), h => h, StringComparer.OrdinalIgnoreCase);
    }

    /// <inheritdoc/>
    public IEnumerable<string> GetSupportedTypes() => _handlers.Keys;

    /// <inheritdoc/>
    public ISchemaTypeHandler? GetHandler(string typeName)
    {
        return _handlers.TryGetValue(typeName.ToUpperInvariant(), out var handler) ? handler : null;
    }

    /// <inheritdoc/>
    public bool IsSupported(string typeName)
    {
        return _handlers.ContainsKey(typeName.ToUpperInvariant());
    }
}

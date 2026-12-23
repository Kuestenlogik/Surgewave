namespace Kuestenlogik.Surgewave.Schema.Registry;

/// <summary>
/// Abstraction over the schema store — enables local (embedded) and remote
/// (standalone) implementations. Inference, evolution, and migration services
/// depend on this interface rather than the concrete <see cref="SchemaStore"/>.
/// </summary>
public interface ISchemaStore
{
    /// <summary>The names of all subjects, on request with those that were deleted but not permanently.</summary>
    IReadOnlyList<string> GetSubjects(bool includeDeleted = false);

    /// <summary>
    /// The version numbers of the subject, on request with those that were deleted but not permanently.
    /// </summary>
    IReadOnlyList<int> GetVersions(string subject, bool includeDeleted = false);

    /// <summary>The given version of the subject, or <c>null</c> if there is none.</summary>
    Schema? GetSchema(string subject, int version);

    /// <summary>The latest version of the subject, or <c>null</c> if there is none.</summary>
    Schema? GetLatestSchema(string subject);

    /// <summary>The schema of the given id, or <c>null</c> if there is none.</summary>
    Schema? GetSchemaById(int id);

    /// <summary>
    /// Registers the schema as the next version of the subject. A schema the subject holds already is given back as
    /// it is.
    /// </summary>
    Schema RegisterSchema(string subject, string schemaString, SchemaType schemaType, IReadOnlyList<SchemaReference>? references = null);

    /// <summary>
    /// Deletes the subject and gives back the versions it had. Only a permanent deletion removes the schemas.
    /// </summary>
    IReadOnlyList<int> DeleteSubject(string subject, bool permanent = false);

    /// <summary>
    /// Deletes one version of the subject and gives it back, or <c>null</c> if there is none. Only a permanent
    /// deletion removes the schema.
    /// </summary>
    int? DeleteVersion(string subject, int version, bool permanent = false);

    /// <summary>The compatibility mode that applies to the subject.</summary>
    CompatibilityMode GetCompatibility(string subject);

    /// <summary>Sets the compatibility mode of the subject.</summary>
    void SetCompatibility(string subject, CompatibilityMode compatibility);

    /// <summary>The versions a new schema has to be compared with in the given mode.</summary>
    IReadOnlyList<Schema> GetSchemasForCompatibilityCheck(string subject, CompatibilityMode mode);
}

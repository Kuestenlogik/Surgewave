using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Schema.Registry;
using SchemaOps = Kuestenlogik.Surgewave.Broker.Native.Operations.Schema;

namespace Kuestenlogik.Surgewave.Broker.Native.Handlers;

/// <summary>
/// Handler for native protocol Schema Registry operations.
/// </summary>
/// <remarks>
/// A broker without a registry of its own answers every one of them with
/// <see cref="SurgewaveErrorCode.SchemaRegistryDisabled"/>. A broker whose REST API takes a bearer token answers with
/// <see cref="SurgewaveErrorCode.AuthorizationFailed"/>: the native protocol carries no token, and would otherwise be a
/// way past the one the registry asks for over REST and gRPC.
/// </remarks>
public sealed class NativeSchemaRegistryHandler : NativeHandlerBase
{
    private static readonly SurgewaveOpCode[] OpCodes =
    [
        SurgewaveOpCode.ListSubjects,
        SurgewaveOpCode.GetSubjectVersions,
        SurgewaveOpCode.RegisterSchema,
        SurgewaveOpCode.GetSchemaById,
        SurgewaveOpCode.GetSchemaByVersion,
        SurgewaveOpCode.DeleteSubject,
        SurgewaveOpCode.DeleteSchemaVersion,
        SurgewaveOpCode.CheckCompatibility,
        SurgewaveOpCode.GetCompatibilityConfig,
        SurgewaveOpCode.SetCompatibilityConfig,
        SurgewaveOpCode.GetSchemaTypes,
    ];

    private readonly (SurgewaveErrorCode Code, string Message)? _refusal;

    /// <summary>For a broker without a Schema Registry of its own.</summary>
    public NativeSchemaRegistryHandler()
    {
        _refusal = (SurgewaveErrorCode.SchemaRegistryDisabled, "This broker runs no Schema Registry of its own");
    }

    /// <summary>Serves <paramref name="schemaStore"/>.</summary>
    /// <param name="schemaStore">The registry's schemas.</param>
    /// <param name="compatibilityChecker">Decides whether a new version of a schema may be registered.</param>
    /// <param name="tokenRequired">The registry is only for callers with a bearer token, which this protocol cannot carry.</param>
    public NativeSchemaRegistryHandler(SchemaStore schemaStore, CompatibilityChecker compatibilityChecker, bool tokenRequired = false)
    {
        if (tokenRequired)
        {
            _refusal = (SurgewaveErrorCode.AuthorizationFailed,
                "The Schema Registry of this broker takes a bearer token, which the native protocol does not carry; use its REST or gRPC API");
        }

        Register<SchemaOps.ListSubjectsRequest, SchemaOps.ListSubjectsResult>(
            SurgewaveOpCode.ListSubjects, _ => new SchemaOps.ListSubjectsOperation(schemaStore));
        Register<SchemaOps.GetSubjectVersionsRequest, SchemaOps.GetSubjectVersionsResult>(
            SurgewaveOpCode.GetSubjectVersions, _ => new SchemaOps.GetSubjectVersionsOperation(schemaStore));
        Register<SchemaOps.RegisterSchemaRequest, SchemaOps.RegisterSchemaResult>(
            SurgewaveOpCode.RegisterSchema, _ => new SchemaOps.RegisterSchemaOperation(schemaStore, compatibilityChecker));
        Register<SchemaOps.GetSchemaByIdRequest, SchemaOps.GetSchemaByIdResult>(
            SurgewaveOpCode.GetSchemaById, _ => new SchemaOps.GetSchemaByIdOperation(schemaStore));
        Register<SchemaOps.GetSchemaByVersionRequest, SchemaOps.GetSchemaByVersionResult>(
            SurgewaveOpCode.GetSchemaByVersion, _ => new SchemaOps.GetSchemaByVersionOperation(schemaStore));
        Register<SchemaOps.DeleteSubjectRequest, SchemaOps.DeleteSubjectResult>(
            SurgewaveOpCode.DeleteSubject, _ => new SchemaOps.DeleteSubjectOperation(schemaStore));
        Register<SchemaOps.DeleteSchemaVersionRequest, SchemaOps.DeleteSchemaVersionResult>(
            SurgewaveOpCode.DeleteSchemaVersion, _ => new SchemaOps.DeleteSchemaVersionOperation(schemaStore));
        Register<SchemaOps.CheckCompatibilityRequest, SchemaOps.CheckCompatibilityResult>(
            SurgewaveOpCode.CheckCompatibility, _ => new SchemaOps.CheckCompatibilityOperation(schemaStore, compatibilityChecker));
        Register<SchemaOps.GetCompatibilityConfigRequest, SchemaOps.GetCompatibilityConfigResult>(
            SurgewaveOpCode.GetCompatibilityConfig, _ => new SchemaOps.GetCompatibilityConfigOperation(schemaStore));
        Register<SchemaOps.SetCompatibilityConfigRequest, SchemaOps.SetCompatibilityConfigResult>(
            SurgewaveOpCode.SetCompatibilityConfig, _ => new SchemaOps.SetCompatibilityConfigOperation(schemaStore));
        RegisterNoRequest<SchemaOps.GetSchemaTypesResult>(
            SurgewaveOpCode.GetSchemaTypes, _ => new SchemaOps.GetSchemaTypesOperation(compatibilityChecker));
    }

    /// <inheritdoc />
    public override IEnumerable<SurgewaveOpCode> SupportedOpCodes => OpCodes;

    /// <inheritdoc />
    protected override Task? PreExecuteCheck(NativeRequestContext context, CancellationToken cancellationToken) =>
        _refusal is { } refusal
            ? context.SendErrorAsync(context.Header.RequestId, context.Header.OpCode, refusal.Code, refusal.Message, cancellationToken)
            : null;
}

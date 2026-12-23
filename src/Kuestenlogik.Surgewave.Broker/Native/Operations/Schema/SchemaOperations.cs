using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Schema;
using Kuestenlogik.Surgewave.Schema.Registry;
using SchemaRegistry = Kuestenlogik.Surgewave.Schema.Registry;

namespace Kuestenlogik.Surgewave.Broker.Native.Operations.Schema;

#region List Subjects

/// <summary>Asks for the subjects.</summary>
public readonly record struct ListSubjectsRequest
{
    /// <summary>Whether to list deleted ones as well.</summary>
    public required bool IncludeDeleted { get; init; }
}

/// <summary>The subjects.</summary>
public readonly record struct ListSubjectsResult
{
    /// <summary>The subjects.</summary>
    public required IReadOnlyList<string> Subjects { get; init; }
}

/// <summary>Lists the subjects.</summary>
public sealed class ListSubjectsOperation : IOperationHandler<ListSubjectsRequest, ListSubjectsResult>
{
    private readonly SchemaStore _schemaStore;

    /// <summary>Creates the operation.</summary>
    public ListSubjectsOperation(SchemaStore schemaStore) => _schemaStore = schemaStore;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.ListSubjects;

    /// <inheritdoc/>
    public ListSubjectsRequest ParseRequest(ref SurgewavePayloadReader reader)
        => new() { IncludeDeleted = reader.Remaining > 0 && reader.ReadUInt8() == 1 };

    /// <inheritdoc/>
    public void ValidateRequest(in ListSubjectsRequest request) { }

    /// <inheritdoc/>
    public Task<ListSubjectsResult> ExecuteAsync(ListSubjectsRequest request, CancellationToken cancellationToken)
    {
        var subjects = _schemaStore.GetSubjects(request.IncludeDeleted);
        return Task.FromResult(new ListSubjectsResult { Subjects = subjects });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in ListSubjectsResult response)
    {
        writer.WriteInt32(response.Subjects.Count);
        foreach (var subject in response.Subjects)
            writer.WriteString(subject);
    }
}

#endregion

#region Get Subject Versions

/// <summary>Asks for the versions of a subject.</summary>
public readonly record struct GetSubjectVersionsRequest
{
    /// <summary>Subject the schema is in.</summary>
    public required string Subject { get; init; }

    /// <summary>Whether to list deleted ones as well.</summary>
    public required bool IncludeDeleted { get; init; }
}

/// <summary>The versions of a subject.</summary>
public readonly record struct GetSubjectVersionsResult
{
    /// <summary>The versions.</summary>
    public required IReadOnlyList<int> Versions { get; init; }
}

/// <summary>Lists the versions of a subject.</summary>
public sealed class GetSubjectVersionsOperation : IOperationHandler<GetSubjectVersionsRequest, GetSubjectVersionsResult>
{
    private readonly SchemaStore _schemaStore;

    /// <summary>Creates the operation.</summary>
    public GetSubjectVersionsOperation(SchemaStore schemaStore) => _schemaStore = schemaStore;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.GetSubjectVersions;

    /// <inheritdoc/>
    public GetSubjectVersionsRequest ParseRequest(ref SurgewavePayloadReader reader)
        => new()
        {
            Subject = reader.ReadString() ?? string.Empty,
            IncludeDeleted = reader.Remaining > 0 && reader.ReadUInt8() == 1
        };

    /// <inheritdoc/>
    public void ValidateRequest(in GetSubjectVersionsRequest request) { }

    /// <inheritdoc/>
    public Task<GetSubjectVersionsResult> ExecuteAsync(GetSubjectVersionsRequest request, CancellationToken cancellationToken)
    {
        var versions = _schemaStore.GetVersions(request.Subject, request.IncludeDeleted);

        if (versions.Count == 0 && _schemaStore.GetLatestSchema(request.Subject) == null)
            throw new SurgewaveOperationException(SurgewaveErrorCode.SubjectNotFound, $"Subject '{request.Subject}' not found");

        return Task.FromResult(new GetSubjectVersionsResult { Versions = versions });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in GetSubjectVersionsResult response)
    {
        writer.WriteInt32(response.Versions.Count);
        foreach (var version in response.Versions)
            writer.WriteInt32(version);
    }
}

#endregion

#region Register Schema

/// <summary>Asks to register a schema.</summary>
public readonly record struct RegisterSchemaRequest
{
    /// <summary>Subject the schema is in.</summary>
    public required string Subject { get; init; }

    /// <summary>Kind of schema: AVRO, JSON or PROTOBUF.</summary>
    public required string SchemaTypeString { get; init; }

    /// <summary>The schema itself.</summary>
    public required string SchemaString { get; init; }
}

/// <summary>The id and version a schema got.</summary>
public readonly record struct RegisterSchemaResult
{
    /// <summary>The answer as it is sent.</summary>
    public required SchemaRegistrationPayload Response { get; init; }
}

/// <summary>Registers a schema if it goes with earlier versions.</summary>
public sealed class RegisterSchemaOperation : IOperationHandler<RegisterSchemaRequest, RegisterSchemaResult>
{
    private readonly SchemaStore _schemaStore;
    private readonly CompatibilityChecker _compatibilityChecker;

    /// <summary>Creates the operation.</summary>
    public RegisterSchemaOperation(SchemaStore schemaStore, CompatibilityChecker compatibilityChecker)
    {
        _schemaStore = schemaStore;
        _compatibilityChecker = compatibilityChecker;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.RegisterSchema;

    /// <inheritdoc/>
    public RegisterSchemaRequest ParseRequest(ref SurgewavePayloadReader reader)
        => new()
        {
            Subject = reader.ReadString() ?? string.Empty,
            SchemaTypeString = reader.ReadString() ?? "AVRO",
            SchemaString = reader.ReadString() ?? string.Empty
        };

    /// <inheritdoc/>
    public void ValidateRequest(in RegisterSchemaRequest request) { }

    /// <inheritdoc/>
    public Task<RegisterSchemaResult> ExecuteAsync(RegisterSchemaRequest request, CancellationToken cancellationToken)
    {
        if (!SchemaTypes.TryParse(request.SchemaTypeString, out var schemaType))
            throw new SurgewaveOperationException(SurgewaveErrorCode.InvalidSchema, $"Unknown schema type '{request.SchemaTypeString}'");

        var (isValid, error) = _compatibilityChecker.ValidateSchema(request.SchemaString, schemaType);
        if (!isValid)
            throw new SurgewaveOperationException(SurgewaveErrorCode.InvalidSchema, error ?? "Invalid schema");

        var compatibility = _schemaStore.GetCompatibility(request.Subject);
        var existingSchemas = _schemaStore.GetSchemasForCompatibilityCheck(request.Subject, compatibility);
        if (existingSchemas.Count > 0)
        {
            var compatResult = _compatibilityChecker.CheckCompatibility(request.SchemaString, schemaType, existingSchemas, compatibility);
            if (!compatResult.IsCompatible)
            {
                var message = compatResult.Messages != null && compatResult.Messages.Count > 0
                    ? string.Join("; ", compatResult.Messages)
                    : "Schema is incompatible with existing version";
                throw new SurgewaveOperationException(SurgewaveErrorCode.IncompatibleSchema, message);
            }
        }

        var schema = _schemaStore.RegisterSchema(request.Subject, request.SchemaString, schemaType);

        return Task.FromResult(new RegisterSchemaResult
        {
            Response = new SchemaRegistrationPayload { SchemaId = schema.Id, Version = schema.Version }
        });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in RegisterSchemaResult response)
        => response.Response.WriteTo(writer);
}

#endregion

#region Get Schema By Id

/// <summary>Asks for a schema by its id.</summary>
public readonly record struct GetSchemaByIdRequest
{
    /// <summary>Id of the schema.</summary>
    public required int SchemaId { get; init; }
}

/// <summary>The schema.</summary>
public readonly record struct GetSchemaByIdResult
{
    /// <summary>The answer as it is sent.</summary>
    public required SchemaPayload Response { get; init; }
}

/// <summary>Finds a schema by its id.</summary>
public sealed class GetSchemaByIdOperation : IOperationHandler<GetSchemaByIdRequest, GetSchemaByIdResult>
{
    private readonly SchemaStore _schemaStore;

    /// <summary>Creates the operation.</summary>
    public GetSchemaByIdOperation(SchemaStore schemaStore) => _schemaStore = schemaStore;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.GetSchemaById;

    /// <inheritdoc/>
    public GetSchemaByIdRequest ParseRequest(ref SurgewavePayloadReader reader)
        => new() { SchemaId = reader.ReadInt32() };

    /// <inheritdoc/>
    public void ValidateRequest(in GetSchemaByIdRequest request) { }

    /// <inheritdoc/>
    public Task<GetSchemaByIdResult> ExecuteAsync(GetSchemaByIdRequest request, CancellationToken cancellationToken)
    {
        var schema = _schemaStore.GetSchemaById(request.SchemaId);
        if (schema == null)
            throw new SurgewaveOperationException(SurgewaveErrorCode.SchemaNotFound, $"Schema with ID {request.SchemaId} not found");

        return Task.FromResult(new GetSchemaByIdResult { Response = ConvertToPayload(schema) });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in GetSchemaByIdResult response)
        => response.Response.WriteTo(writer);

    private static SchemaPayload ConvertToPayload(SchemaRegistry.Schema schema)
    {
        IReadOnlyList<SchemaReferencePayload>? references = null;
        if (schema.References != null && schema.References.Count > 0)
        {
            var refList = new SchemaReferencePayload[schema.References.Count];
            for (int i = 0; i < schema.References.Count; i++)
            {
                var reference = schema.References[i];
                refList[i] = new SchemaReferencePayload
                {
                    Name = reference.Name,
                    Subject = reference.Subject,
                    Version = reference.Version
                };
            }
            references = refList;
        }

        return new SchemaPayload
        {
            Id = schema.Id,
            Subject = schema.Subject,
            Version = schema.Version,
            SchemaType = (byte)schema.SchemaType,
            SchemaString = schema.SchemaString,
            References = references
        };
    }
}

#endregion

#region Get Schema By Version

/// <summary>Asks for a schema by its subject and version.</summary>
public readonly record struct GetSchemaByVersionRequest
{
    /// <summary>Subject the schema is in.</summary>
    public required string Subject { get; init; }

    /// <summary>Version of the schema.</summary>
    public required int Version { get; init; }
}

/// <summary>The schema.</summary>
public readonly record struct GetSchemaByVersionResult
{
    /// <summary>The answer as it is sent.</summary>
    public required SchemaPayload Response { get; init; }
}

/// <summary>Finds a schema by its subject and version.</summary>
public sealed class GetSchemaByVersionOperation : IOperationHandler<GetSchemaByVersionRequest, GetSchemaByVersionResult>
{
    private readonly SchemaStore _schemaStore;

    /// <summary>Creates the operation.</summary>
    public GetSchemaByVersionOperation(SchemaStore schemaStore) => _schemaStore = schemaStore;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.GetSchemaByVersion;

    /// <inheritdoc/>
    public GetSchemaByVersionRequest ParseRequest(ref SurgewavePayloadReader reader)
        => new()
        {
            Subject = reader.ReadString() ?? string.Empty,
            Version = reader.ReadInt32()
        };

    /// <inheritdoc/>
    public void ValidateRequest(in GetSchemaByVersionRequest request) { }

    /// <inheritdoc/>
    public Task<GetSchemaByVersionResult> ExecuteAsync(GetSchemaByVersionRequest request, CancellationToken cancellationToken)
    {
        SchemaRegistry.Schema? schema = request.Version == -1
            ? _schemaStore.GetLatestSchema(request.Subject)
            : _schemaStore.GetSchema(request.Subject, request.Version);

        if (schema == null)
        {
            var errorCode = request.Version == -1 ? SurgewaveErrorCode.SubjectNotFound : SurgewaveErrorCode.VersionNotFound;
            var message = request.Version == -1
                ? $"Subject '{request.Subject}' not found"
                : $"Version {request.Version} not found for subject '{request.Subject}'";
            throw new SurgewaveOperationException(errorCode, message);
        }

        return Task.FromResult(new GetSchemaByVersionResult { Response = ConvertToPayload(schema) });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in GetSchemaByVersionResult response)
        => response.Response.WriteTo(writer);

    private static SchemaPayload ConvertToPayload(SchemaRegistry.Schema schema)
    {
        IReadOnlyList<SchemaReferencePayload>? references = null;
        if (schema.References != null && schema.References.Count > 0)
        {
            var refList = new SchemaReferencePayload[schema.References.Count];
            for (int i = 0; i < schema.References.Count; i++)
            {
                var reference = schema.References[i];
                refList[i] = new SchemaReferencePayload
                {
                    Name = reference.Name,
                    Subject = reference.Subject,
                    Version = reference.Version
                };
            }
            references = refList;
        }

        return new SchemaPayload
        {
            Id = schema.Id,
            Subject = schema.Subject,
            Version = schema.Version,
            SchemaType = (byte)schema.SchemaType,
            SchemaString = schema.SchemaString,
            References = references
        };
    }
}

#endregion

#region Delete Subject

/// <summary>Asks to delete a subject.</summary>
public readonly record struct DeleteSubjectRequest
{
    /// <summary>Subject the schema is in.</summary>
    public required string Subject { get; init; }

    /// <summary>Whether it is gone for good; otherwise it can be brought back.</summary>
    public required bool Permanent { get; init; }
}

/// <summary>The versions that were deleted.</summary>
public readonly record struct DeleteSubjectResult
{
    /// <summary>The versions that were deleted.</summary>
    public required IReadOnlyList<int> DeletedVersions { get; init; }
}

/// <summary>Deletes a subject.</summary>
public sealed class DeleteSubjectOperation : IOperationHandler<DeleteSubjectRequest, DeleteSubjectResult>
{
    private readonly SchemaStore _schemaStore;

    /// <summary>Creates the operation.</summary>
    public DeleteSubjectOperation(SchemaStore schemaStore) => _schemaStore = schemaStore;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.DeleteSubject;

    /// <inheritdoc/>
    public DeleteSubjectRequest ParseRequest(ref SurgewavePayloadReader reader)
        => new()
        {
            Subject = reader.ReadString() ?? string.Empty,
            Permanent = reader.Remaining > 0 && reader.ReadUInt8() == 1
        };

    /// <inheritdoc/>
    public void ValidateRequest(in DeleteSubjectRequest request) { }

    /// <inheritdoc/>
    public Task<DeleteSubjectResult> ExecuteAsync(DeleteSubjectRequest request, CancellationToken cancellationToken)
    {
        var deletedVersions = _schemaStore.DeleteSubject(request.Subject, request.Permanent);

        if (deletedVersions.Count == 0)
            throw new SurgewaveOperationException(SurgewaveErrorCode.SubjectNotFound, $"Subject '{request.Subject}' not found");

        return Task.FromResult(new DeleteSubjectResult { DeletedVersions = deletedVersions });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in DeleteSubjectResult response)
    {
        writer.WriteInt32(response.DeletedVersions.Count);
        foreach (var version in response.DeletedVersions)
            writer.WriteInt32(version);
    }
}

#endregion

#region Delete Schema Version

/// <summary>Asks to delete a version of a subject.</summary>
public readonly record struct DeleteSchemaVersionRequest
{
    /// <summary>Subject the schema is in.</summary>
    public required string Subject { get; init; }

    /// <summary>Version of the schema.</summary>
    public required int Version { get; init; }

    /// <summary>Whether it is gone for good; otherwise it can be brought back.</summary>
    public required bool Permanent { get; init; }
}

/// <summary>The version that was deleted.</summary>
public readonly record struct DeleteSchemaVersionResult
{
    /// <summary>The version that was deleted.</summary>
    public required int DeletedVersion { get; init; }
}

/// <summary>Deletes a version of a subject.</summary>
public sealed class DeleteSchemaVersionOperation : IOperationHandler<DeleteSchemaVersionRequest, DeleteSchemaVersionResult>
{
    private readonly SchemaStore _schemaStore;

    /// <summary>Creates the operation.</summary>
    public DeleteSchemaVersionOperation(SchemaStore schemaStore) => _schemaStore = schemaStore;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.DeleteSchemaVersion;

    /// <inheritdoc/>
    public DeleteSchemaVersionRequest ParseRequest(ref SurgewavePayloadReader reader)
        => new()
        {
            Subject = reader.ReadString() ?? string.Empty,
            Version = reader.ReadInt32(),
            Permanent = reader.Remaining > 0 && reader.ReadUInt8() == 1
        };

    /// <inheritdoc/>
    public void ValidateRequest(in DeleteSchemaVersionRequest request) { }

    /// <inheritdoc/>
    public Task<DeleteSchemaVersionResult> ExecuteAsync(DeleteSchemaVersionRequest request, CancellationToken cancellationToken)
    {
        var deletedVersion = _schemaStore.DeleteVersion(request.Subject, request.Version, request.Permanent);

        if (deletedVersion == null)
            throw new SurgewaveOperationException(SurgewaveErrorCode.VersionNotFound,
                $"Version {request.Version} not found for subject '{request.Subject}'");

        return Task.FromResult(new DeleteSchemaVersionResult { DeletedVersion = deletedVersion.Value });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in DeleteSchemaVersionResult response)
        => writer.WriteInt32(response.DeletedVersion);
}

#endregion

#region Check Compatibility

/// <summary>Asks whether a schema could be registered.</summary>
public readonly record struct CheckCompatibilityRequest
{
    /// <summary>Subject the schema is in.</summary>
    public required string Subject { get; init; }

    /// <summary>Kind of schema: AVRO, JSON or PROTOBUF.</summary>
    public required string SchemaTypeString { get; init; }

    /// <summary>The schema itself.</summary>
    public required string SchemaString { get; init; }

    /// <summary>Version to hold it against.</summary>
    public required int VersionToCheck { get; init; }
}

/// <summary>Whether the schema could be registered.</summary>
public readonly record struct CheckCompatibilityResult
{
    /// <summary>The answer as it is sent.</summary>
    public required CompatibilityResultPayload Response { get; init; }
}

/// <summary>Holds a schema against an earlier version.</summary>
public sealed class CheckCompatibilityOperation : IOperationHandler<CheckCompatibilityRequest, CheckCompatibilityResult>
{
    private readonly SchemaStore _schemaStore;
    private readonly CompatibilityChecker _compatibilityChecker;

    /// <summary>Creates the operation.</summary>
    public CheckCompatibilityOperation(SchemaStore schemaStore, CompatibilityChecker compatibilityChecker)
    {
        _schemaStore = schemaStore;
        _compatibilityChecker = compatibilityChecker;
    }

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.CheckCompatibility;

    /// <inheritdoc/>
    public CheckCompatibilityRequest ParseRequest(ref SurgewavePayloadReader reader)
        => new()
        {
            Subject = reader.ReadString() ?? string.Empty,
            SchemaTypeString = reader.ReadString() ?? "AVRO",
            SchemaString = reader.ReadString() ?? string.Empty,
            VersionToCheck = reader.Remaining >= 4 ? reader.ReadInt32() : -1
        };

    /// <inheritdoc/>
    public void ValidateRequest(in CheckCompatibilityRequest request) { }

    /// <inheritdoc/>
    public Task<CheckCompatibilityResult> ExecuteAsync(CheckCompatibilityRequest request, CancellationToken cancellationToken)
    {
        if (!SchemaTypes.TryParse(request.SchemaTypeString, out var schemaType))
            throw new SurgewaveOperationException(SurgewaveErrorCode.InvalidSchema, $"Unknown schema type '{request.SchemaTypeString}'");

        var compatibility = _schemaStore.GetCompatibility(request.Subject);

        IReadOnlyList<SchemaRegistry.Schema> existingSchemas;
        if (request.VersionToCheck > 0)
        {
            var specific = _schemaStore.GetSchema(request.Subject, request.VersionToCheck);
            existingSchemas = specific != null ? [specific] : [];
        }
        else
        {
            existingSchemas = _schemaStore.GetSchemasForCompatibilityCheck(request.Subject, compatibility);
        }

        var result = _compatibilityChecker.CheckCompatibility(request.SchemaString, schemaType, existingSchemas, compatibility);

        return Task.FromResult(new CheckCompatibilityResult
        {
            Response = new CompatibilityResultPayload { IsCompatible = result.IsCompatible, Messages = result.Messages }
        });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in CheckCompatibilityResult response)
        => response.Response.WriteTo(writer);
}

#endregion

#region Get Compatibility Config

/// <summary>Asks what new versions must stay compatible with.</summary>
public readonly record struct GetCompatibilityConfigRequest
{
    /// <summary>The subject; null for all.</summary>
    public required string? Subject { get; init; }
}

/// <summary>What new versions must stay compatible with.</summary>
public readonly record struct GetCompatibilityConfigResult
{
    /// <summary>What new versions must stay compatible with, such as <c>BACKWARD</c>.</summary>
    public required string Compatibility { get; init; }

    /// <summary>Whether the setting is that of all subjects.</summary>
    public required bool IsGlobal { get; init; }
}

/// <summary>Finds what new versions must stay compatible with.</summary>
public sealed class GetCompatibilityConfigOperation : IOperationHandler<GetCompatibilityConfigRequest, GetCompatibilityConfigResult>
{
    private readonly SchemaStore _schemaStore;

    /// <summary>Creates the operation.</summary>
    public GetCompatibilityConfigOperation(SchemaStore schemaStore) => _schemaStore = schemaStore;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.GetCompatibilityConfig;

    /// <inheritdoc/>
    public GetCompatibilityConfigRequest ParseRequest(ref SurgewavePayloadReader reader)
        => new() { Subject = reader.Remaining > 0 ? reader.ReadString() : null };

    /// <inheritdoc/>
    public void ValidateRequest(in GetCompatibilityConfigRequest request) { }

    /// <inheritdoc/>
    public Task<GetCompatibilityConfigResult> ExecuteAsync(GetCompatibilityConfigRequest request, CancellationToken cancellationToken)
    {
        CompatibilityMode compatibility;
        bool isGlobal;

        if (string.IsNullOrEmpty(request.Subject))
        {
            compatibility = _schemaStore.GlobalCompatibility;
            isGlobal = true;
        }
        else
        {
            compatibility = _schemaStore.GetCompatibility(request.Subject);
            isGlobal = false;
        }

        return Task.FromResult(new GetCompatibilityConfigResult
        {
            Compatibility = compatibility.ToString().ToUpperInvariant(),
            IsGlobal = isGlobal
        });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in GetCompatibilityConfigResult response)
    {
        writer.WriteString(response.Compatibility);
        writer.WriteUInt8(response.IsGlobal ? (byte)1 : (byte)0);
    }
}

#endregion

#region Set Compatibility Config

/// <summary>Asks to change what new versions must stay compatible with.</summary>
public readonly record struct SetCompatibilityConfigRequest
{
    /// <summary>The subject; null for all.</summary>
    public required string? Subject { get; init; }

    /// <summary>What new versions must stay compatible with, such as <c>BACKWARD</c>.</summary>
    public required string CompatibilityString { get; init; }
}

/// <summary>What new versions must now stay compatible with.</summary>
public readonly record struct SetCompatibilityConfigResult
{
    /// <summary>What new versions must stay compatible with, such as <c>BACKWARD</c>.</summary>
    public required string Compatibility { get; init; }
}

/// <summary>Changes what new versions must stay compatible with.</summary>
public sealed class SetCompatibilityConfigOperation : IOperationHandler<SetCompatibilityConfigRequest, SetCompatibilityConfigResult>
{
    private readonly SchemaStore _schemaStore;

    /// <summary>Creates the operation.</summary>
    public SetCompatibilityConfigOperation(SchemaStore schemaStore) => _schemaStore = schemaStore;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.SetCompatibilityConfig;

    /// <inheritdoc/>
    public SetCompatibilityConfigRequest ParseRequest(ref SurgewavePayloadReader reader)
        => new()
        {
            Subject = reader.ReadString(),
            CompatibilityString = reader.ReadString() ?? "BACKWARD"
        };

    /// <inheritdoc/>
    public void ValidateRequest(in SetCompatibilityConfigRequest request) { }

    /// <inheritdoc/>
    public Task<SetCompatibilityConfigResult> ExecuteAsync(SetCompatibilityConfigRequest request, CancellationToken cancellationToken)
    {
        if (!Enum.TryParse<CompatibilityMode>(request.CompatibilityString, true, out var compatibility))
            throw new SurgewaveOperationException(SurgewaveErrorCode.InvalidConfig, $"Invalid compatibility mode: {request.CompatibilityString}");

        if (string.IsNullOrEmpty(request.Subject))
            _schemaStore.GlobalCompatibility = compatibility;
        else
            _schemaStore.SetCompatibility(request.Subject, compatibility);

        return Task.FromResult(new SetCompatibilityConfigResult { Compatibility = compatibility.ToString().ToUpperInvariant() });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in SetCompatibilityConfigResult response)
        => writer.WriteString(response.Compatibility);
}

#endregion

#region Get Schema Types

/// <summary>The kinds of schemas.</summary>
public readonly record struct GetSchemaTypesResult
{
    /// <summary>Names of the kinds.</summary>
    public required IReadOnlyList<string> Types { get; init; }
}

/// <summary>Lists the kinds of schemas.</summary>
public sealed class GetSchemaTypesOperation : INoRequestOperationHandler<GetSchemaTypesResult>
{
    private readonly CompatibilityChecker _compatibilityChecker;

    /// <summary>Creates the operation.</summary>
    public GetSchemaTypesOperation(CompatibilityChecker compatibilityChecker) => _compatibilityChecker = compatibilityChecker;

    /// <inheritdoc/>
    public SurgewaveOpCode OpCode => SurgewaveOpCode.GetSchemaTypes;

    /// <inheritdoc/>
    public Task<GetSchemaTypesResult> ExecuteAsync(CancellationToken cancellationToken)
    {
        var types = _compatibilityChecker.GetSupportedTypes().ToList();
        return Task.FromResult(new GetSchemaTypesResult { Types = types });
    }

    /// <inheritdoc/>
    public void WriteResponse(IPayloadWriter writer, in GetSchemaTypesResult response)
    {
        writer.WriteInt32(response.Types.Count);
        foreach (var type in response.Types)
            writer.WriteString(type);
    }
}

#endregion

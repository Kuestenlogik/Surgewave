namespace Kuestenlogik.Surgewave.Protocol.Kafka.Requests;

/// <summary>
/// Kafka DescribeAcls request (API Key 29)
/// Lists ACLs matching the specified filter.
/// </summary>
public sealed class DescribeAclsRequest : KafkaRequest
{
    /// <summary>The resource type.</summary>
    public required AclResourceTypeFilter ResourceTypeFilter { get; init; }

    /// <summary>The resource name, or null to match any resource name.</summary>
    public string? ResourceNameFilter { get; init; }

    /// <summary>The resource pattern to match.</summary>
    public required AclPatternTypeFilter PatternTypeFilter { get; init; }

    /// <summary>The principal to match, or null to match any principal.</summary>
    public string? PrincipalFilter { get; init; }

    /// <summary>The host to match, or null to match any host.</summary>
    public string? HostFilter { get; init; }

    /// <summary>The operation to match.</summary>
    public required AclOperationFilter OperationFilter { get; init; }

    /// <summary>The permission to match.</summary>
    public required AclPermissionTypeFilter PermissionTypeFilter { get; init; }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        writer.WriteInt8((sbyte)ResourceTypeFilter);
        writer.WriteString(ResourceNameFilter, flexible);
        if (ApiVersion >= 1)
        {
            writer.WriteInt8((sbyte)PatternTypeFilter);
        }

        writer.WriteString(PrincipalFilter, flexible);
        writer.WriteString(HostFilter, flexible);
        writer.WriteInt8((sbyte)OperationFilter);
        writer.WriteInt8((sbyte)PermissionTypeFilter);
        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static DescribeAclsRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = apiVersion >= 2;

        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remainingBytes = new byte[stream.Length - stream.Position];
            stream.ReadExactly(remainingBytes, 0, remainingBytes.Length);
            var protocolReader = new KafkaProtocolReader(remainingBytes);

            var resourceTypeFilter = (AclResourceTypeFilter)protocolReader.ReadInt8();
            var resourceNameFilter = protocolReader.ReadCompactString();
            var patternTypeFilter = (AclPatternTypeFilter)protocolReader.ReadInt8();
            var principalFilter = protocolReader.ReadCompactString();
            var hostFilter = protocolReader.ReadCompactString();
            var operationFilter = (AclOperationFilter)protocolReader.ReadInt8();
            var permissionTypeFilter = (AclPermissionTypeFilter)protocolReader.ReadInt8();
            protocolReader.ReadVarInt(); // tagged fields

            return new DescribeAclsRequest
            {
                ApiKey = ApiKey.DescribeAcls,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                ResourceTypeFilter = resourceTypeFilter,
                ResourceNameFilter = resourceNameFilter,
                PatternTypeFilter = patternTypeFilter,
                PrincipalFilter = principalFilter,
                HostFilter = hostFilter,
                OperationFilter = operationFilter,
                PermissionTypeFilter = permissionTypeFilter
            };
        }
        else
        {
            var resourceTypeFilter = (AclResourceTypeFilter)reader.ReadByte();
            var resourceNameFilter = BinaryHelpers.ReadNullableString(reader);
            var patternTypeFilter = apiVersion >= 1 ? (AclPatternTypeFilter)reader.ReadByte() : AclPatternTypeFilter.Literal;
            var principalFilter = BinaryHelpers.ReadNullableString(reader);
            var hostFilter = BinaryHelpers.ReadNullableString(reader);
            var operationFilter = (AclOperationFilter)reader.ReadByte();
            var permissionTypeFilter = (AclPermissionTypeFilter)reader.ReadByte();

            return new DescribeAclsRequest
            {
                ApiKey = ApiKey.DescribeAcls,
                ApiVersion = apiVersion,
                CorrelationId = correlationId,
                ClientId = clientId,
                ResourceTypeFilter = resourceTypeFilter,
                ResourceNameFilter = resourceNameFilter,
                PatternTypeFilter = patternTypeFilter,
                PrincipalFilter = principalFilter,
                HostFilter = hostFilter,
                OperationFilter = operationFilter,
                PermissionTypeFilter = permissionTypeFilter
            };
        }
    }
}

/// <summary>
/// Kafka CreateAcls request (API Key 30)
/// Creates new ACL bindings.
/// </summary>
public sealed class CreateAclsRequest : KafkaRequest
{
    /// <summary>The ACLs that we want to create.</summary>
    public required List<AclCreation> Creations { get; init; }

    /// <summary>An access control entry to create, as the request carries it.</summary>
    public sealed class AclCreation
    {
        /// <summary>The type of the resource.</summary>
        public required AclResourceTypeFilter ResourceType { get; init; }

        /// <summary>The resource name for the ACL.</summary>
        public required string ResourceName { get; init; }

        /// <summary>How the name of the resource is compared.</summary>
        public required AclPatternTypeFilter PatternType { get; init; }

        /// <summary>The principal for the ACL.</summary>
        public required string Principal { get; init; }

        /// <summary>The host for the ACL.</summary>
        public required string Host { get; init; }

        /// <summary>The operation type for the ACL (read, write, etc.).</summary>
        public required AclOperationFilter Operation { get; init; }

        /// <summary>The permission type for the ACL (allow, deny, etc.).</summary>
        public required AclPermissionTypeFilter PermissionType { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        writer.WriteArray(Creations, flexible, creation =>
        {
            writer.WriteInt8((sbyte)creation.ResourceType);
            writer.WriteString(creation.ResourceName, flexible);
            if (ApiVersion >= 1)
            {
                writer.WriteInt8((sbyte)creation.PatternType);
            }

            writer.WriteString(creation.Principal, flexible);
            writer.WriteString(creation.Host, flexible);
            writer.WriteInt8((sbyte)creation.Operation);
            writer.WriteInt8((sbyte)creation.PermissionType);
            writer.WriteNoTaggedFields(flexible);
        });
        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static CreateAclsRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = apiVersion >= 2;
        var creations = new List<AclCreation>();

        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remainingBytes = new byte[stream.Length - stream.Position];
            stream.ReadExactly(remainingBytes, 0, remainingBytes.Length);
            var protocolReader = new KafkaProtocolReader(remainingBytes);

            var creationCount = protocolReader.ReadVarInt() - 1;
            for (int i = 0; i < creationCount; i++)
            {
                var resourceType = (AclResourceTypeFilter)protocolReader.ReadInt8();
                var resourceName = protocolReader.ReadCompactString()!;
                var patternType = (AclPatternTypeFilter)protocolReader.ReadInt8();
                var principal = protocolReader.ReadCompactString()!;
                var host = protocolReader.ReadCompactString()!;
                var operation = (AclOperationFilter)protocolReader.ReadInt8();
                var permissionType = (AclPermissionTypeFilter)protocolReader.ReadInt8();
                protocolReader.ReadVarInt(); // tagged fields

                creations.Add(new AclCreation
                {
                    ResourceType = resourceType,
                    ResourceName = resourceName,
                    PatternType = patternType,
                    Principal = principal,
                    Host = host,
                    Operation = operation,
                    PermissionType = permissionType
                });
            }
            protocolReader.ReadVarInt(); // tagged fields
        }
        else
        {
            var creationCount = BinaryHelpers.ReadInt32BigEndian(reader);
            for (int i = 0; i < creationCount; i++)
            {
                var resourceType = (AclResourceTypeFilter)reader.ReadByte();
                var resourceName = BinaryHelpers.ReadString(reader);
                var patternType = apiVersion >= 1 ? (AclPatternTypeFilter)reader.ReadByte() : AclPatternTypeFilter.Literal;
                var principal = BinaryHelpers.ReadString(reader);
                var host = BinaryHelpers.ReadString(reader);
                var operation = (AclOperationFilter)reader.ReadByte();
                var permissionType = (AclPermissionTypeFilter)reader.ReadByte();

                creations.Add(new AclCreation
                {
                    ResourceType = resourceType,
                    ResourceName = resourceName,
                    PatternType = patternType,
                    Principal = principal,
                    Host = host,
                    Operation = operation,
                    PermissionType = permissionType
                });
            }
        }

        return new CreateAclsRequest
        {
            ApiKey = ApiKey.CreateAcls,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            Creations = creations
        };
    }
}

/// <summary>
/// Kafka DeleteAcls request (API Key 31)
/// Deletes ACLs matching the specified filters.
/// </summary>
public sealed class DeleteAclsRequest : KafkaRequest
{
    /// <summary>The filters to use when deleting ACLs.</summary>
    public required List<AclFilter> Filters { get; init; }

    /// <summary>A filter for access control entries to delete, as the request carries it.</summary>
    public sealed class AclFilter
    {
        /// <summary>The resource type.</summary>
        public required AclResourceTypeFilter ResourceTypeFilter { get; init; }

        /// <summary>The resource name, or null to match any resource name.</summary>
        public string? ResourceNameFilter { get; init; }

        /// <summary>The pattern type.</summary>
        public required AclPatternTypeFilter PatternTypeFilter { get; init; }

        /// <summary>The principal filter, or null to accept all principals.</summary>
        public string? PrincipalFilter { get; init; }

        /// <summary>The host filter, or null to accept all hosts.</summary>
        public string? HostFilter { get; init; }

        /// <summary>The operation to match.</summary>
        public required AclOperationFilter OperationFilter { get; init; }

        /// <summary>The permission to match.</summary>
        public required AclPermissionTypeFilter PermissionTypeFilter { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        var flexible = ProtocolVersions.IsFlexible(ApiKey, ApiVersion);

        WriteHeader(writer);
        writer.WriteArray(Filters, flexible, filter =>
        {
            writer.WriteInt8((sbyte)filter.ResourceTypeFilter);
            writer.WriteString(filter.ResourceNameFilter, flexible);
            if (ApiVersion >= 1)
            {
                writer.WriteInt8((sbyte)filter.PatternTypeFilter);
            }

            writer.WriteString(filter.PrincipalFilter, flexible);
            writer.WriteString(filter.HostFilter, flexible);
            writer.WriteInt8((sbyte)filter.OperationFilter);
            writer.WriteInt8((sbyte)filter.PermissionTypeFilter);
            writer.WriteNoTaggedFields(flexible);
        });
        writer.WriteNoTaggedFields(flexible);
    }

    /// <summary>Reads the body of the request in the given version.</summary>
    public static DeleteAclsRequest ReadFrom(BinaryReader reader, short apiVersion, int correlationId, string clientId)
    {
        bool isFlexible = apiVersion >= 2;
        var filters = new List<AclFilter>();

        if (isFlexible)
        {
            var stream = (MemoryStream)reader.BaseStream;
            var remainingBytes = new byte[stream.Length - stream.Position];
            stream.ReadExactly(remainingBytes, 0, remainingBytes.Length);
            var protocolReader = new KafkaProtocolReader(remainingBytes);

            var filterCount = protocolReader.ReadVarInt() - 1;
            for (int i = 0; i < filterCount; i++)
            {
                var resourceTypeFilter = (AclResourceTypeFilter)protocolReader.ReadInt8();
                var resourceNameFilter = protocolReader.ReadCompactString();
                var patternTypeFilter = (AclPatternTypeFilter)protocolReader.ReadInt8();
                var principalFilter = protocolReader.ReadCompactString();
                var hostFilter = protocolReader.ReadCompactString();
                var operationFilter = (AclOperationFilter)protocolReader.ReadInt8();
                var permissionTypeFilter = (AclPermissionTypeFilter)protocolReader.ReadInt8();
                protocolReader.ReadVarInt(); // tagged fields

                filters.Add(new AclFilter
                {
                    ResourceTypeFilter = resourceTypeFilter,
                    ResourceNameFilter = resourceNameFilter,
                    PatternTypeFilter = patternTypeFilter,
                    PrincipalFilter = principalFilter,
                    HostFilter = hostFilter,
                    OperationFilter = operationFilter,
                    PermissionTypeFilter = permissionTypeFilter
                });
            }
            protocolReader.ReadVarInt(); // tagged fields
        }
        else
        {
            var filterCount = BinaryHelpers.ReadInt32BigEndian(reader);
            for (int i = 0; i < filterCount; i++)
            {
                var resourceTypeFilter = (AclResourceTypeFilter)reader.ReadByte();
                var resourceNameFilter = BinaryHelpers.ReadNullableString(reader);
                var patternTypeFilter = apiVersion >= 1 ? (AclPatternTypeFilter)reader.ReadByte() : AclPatternTypeFilter.Literal;
                var principalFilter = BinaryHelpers.ReadNullableString(reader);
                var hostFilter = BinaryHelpers.ReadNullableString(reader);
                var operationFilter = (AclOperationFilter)reader.ReadByte();
                var permissionTypeFilter = (AclPermissionTypeFilter)reader.ReadByte();

                filters.Add(new AclFilter
                {
                    ResourceTypeFilter = resourceTypeFilter,
                    ResourceNameFilter = resourceNameFilter,
                    PatternTypeFilter = patternTypeFilter,
                    PrincipalFilter = principalFilter,
                    HostFilter = hostFilter,
                    OperationFilter = operationFilter,
                    PermissionTypeFilter = permissionTypeFilter
                });
            }
        }

        return new DeleteAclsRequest
        {
            ApiKey = ApiKey.DeleteAcls,
            ApiVersion = apiVersion,
            CorrelationId = correlationId,
            ClientId = clientId,
            Filters = filters
        };
    }
}

#region ACL Filter Enums (match Kafka protocol values)

/// <summary>
/// ACL resource type filter (matches Kafka protocol)
/// </summary>
public enum AclResourceTypeFilter : sbyte
{
    /// <summary>A value this version does not know.</summary>
    Unknown = 0,

    /// <summary>In a filter: any value.</summary>
    Any = 1,

    /// <summary>A topic.</summary>
    Topic = 2,

    /// <summary>A consumer group.</summary>
    Group = 3,

    /// <summary>The cluster itself.</summary>
    Cluster = 4,

    /// <summary>The transactional id of a producer.</summary>
    TransactionalId = 5,

    /// <summary>A delegation token.</summary>
    DelegationToken = 6
}

/// <summary>
/// ACL pattern type filter (matches Kafka protocol)
/// </summary>
public enum AclPatternTypeFilter : sbyte
{
    /// <summary>A value this version does not know.</summary>
    Unknown = 0,

    /// <summary>In a filter: any value.</summary>
    Any = 1,

    /// <summary>Every pattern that covers the given name.</summary>
    Match = 2,

    /// <summary>The name as a whole.</summary>
    Literal = 3,

    /// <summary>Names that begin with the pattern.</summary>
    Prefixed = 4
}

/// <summary>
/// ACL operation filter (matches Kafka protocol)
/// </summary>
public enum AclOperationFilter : sbyte
{
    /// <summary>A value this version does not know.</summary>
    Unknown = 0,

    /// <summary>In a filter: any value.</summary>
    Any = 1,

    /// <summary>Every operation.</summary>
    All = 2,

    /// <summary>Reading records, or committing offsets for a group.</summary>
    Read = 3,

    /// <summary>Writing records.</summary>
    Write = 4,

    /// <summary>Creating the resource.</summary>
    Create = 5,

    /// <summary>Deleting the resource.</summary>
    Delete = 6,

    /// <summary>Changing the resource.</summary>
    Alter = 7,

    /// <summary>Seeing that the resource exists, and its state.</summary>
    Describe = 8,

    /// <summary>The operations between the brokers of a cluster.</summary>
    ClusterAction = 9,

    /// <summary>Reading the configuration of the resource.</summary>
    DescribeConfigs = 10,

    /// <summary>Changing the configuration of the resource.</summary>
    AlterConfigs = 11,

    /// <summary>Producing with an idempotent producer.</summary>
    IdempotentWrite = 12
}

/// <summary>
/// ACL permission type filter (matches Kafka protocol)
/// </summary>
public enum AclPermissionTypeFilter : sbyte
{
    /// <summary>A value this version does not know.</summary>
    Unknown = 0,

    /// <summary>In a filter: any value.</summary>
    Any = 1,

    /// <summary>The operation is denied.</summary>
    Deny = 2,

    /// <summary>The operation is allowed.</summary>
    Allow = 3
}

#endregion

#region ACL Responses

/// <summary>
/// Kafka DescribeAcls response
/// </summary>
public sealed class DescribeAclsResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; }

    /// <summary>The error code, or 0 if there was no error.</summary>
    public ErrorCode ErrorCode { get; init; }

    /// <summary>The error message, or null if there was no error.</summary>
    public string? ErrorMessage { get; init; }

    /// <summary>Each Resource that is referenced in an ACL.</summary>
    public required List<AclResource> Resources { get; init; }

    /// <summary>A resource with its access control entries, as the response carries it.</summary>
    public sealed class AclResource
    {
        /// <summary>The resource type.</summary>
        public required AclResourceTypeFilter ResourceType { get; init; }

        /// <summary>The resource name.</summary>
        public required string ResourceName { get; init; }

        /// <summary>The resource pattern type.</summary>
        public required AclPatternTypeFilter PatternType { get; init; }

        /// <summary>The ACLs.</summary>
        public required List<AclBinding> Acls { get; init; }
    }

    /// <summary>An access control entry, as the response carries it.</summary>
    public sealed class AclBinding
    {
        /// <summary>The ACL principal.</summary>
        public required string Principal { get; init; }

        /// <summary>The ACL host.</summary>
        public required string Host { get; init; }

        /// <summary>The ACL operation.</summary>
        public required AclOperationFilter Operation { get; init; }

        /// <summary>The ACL permission type.</summary>
        public required AclPermissionTypeFilter PermissionType { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 2;

        // Response header
        writer.WriteInt32(CorrelationId);
        if (isFlexible)
        {
            writer.WriteVarInt(0); // header tagged fields
        }

        writer.WriteInt32(ThrottleTimeMs);
        writer.WriteInt16((short)ErrorCode);

        if (isFlexible)
        {
            writer.WriteCompactString(ErrorMessage);
            writer.WriteVarInt(Resources.Count + 1);
        }
        else
        {
            writer.WriteString(ErrorMessage);
            writer.WriteInt32(Resources.Count);
        }

        foreach (var resource in Resources)
        {
            writer.WriteInt8((sbyte)resource.ResourceType);
            if (isFlexible)
            {
                writer.WriteCompactString(resource.ResourceName);
            }
            else
            {
                writer.WriteString(resource.ResourceName);
            }
            writer.WriteInt8((sbyte)resource.PatternType);

            if (isFlexible)
            {
                writer.WriteVarInt(resource.Acls.Count + 1);
            }
            else
            {
                writer.WriteInt32(resource.Acls.Count);
            }

            foreach (var acl in resource.Acls)
            {
                if (isFlexible)
                {
                    writer.WriteCompactString(acl.Principal);
                    writer.WriteCompactString(acl.Host);
                }
                else
                {
                    writer.WriteString(acl.Principal);
                    writer.WriteString(acl.Host);
                }
                writer.WriteInt8((sbyte)acl.Operation);
                writer.WriteInt8((sbyte)acl.PermissionType);
                if (isFlexible)
                {
                    writer.WriteVarInt(0); // tagged fields
                }
            }
            if (isFlexible)
            {
                writer.WriteVarInt(0); // tagged fields
            }
        }
        if (isFlexible)
        {
            writer.WriteVarInt(0); // tagged fields
        }
    }
}

/// <summary>
/// Kafka CreateAcls response
/// </summary>
public sealed class CreateAclsResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; }

    /// <summary>The results for each ACL creation.</summary>
    public required List<AclCreationResult> Results { get; init; }

    /// <summary>An access control entry and its outcome, as the response carries it.</summary>
    public sealed class AclCreationResult
    {
        /// <summary>The result error, or zero if there was no error.</summary>
        public ErrorCode ErrorCode { get; init; }

        /// <summary>The result message, or null if there was no error.</summary>
        public string? ErrorMessage { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 2;

        // Response header
        writer.WriteInt32(CorrelationId);
        if (isFlexible)
        {
            writer.WriteVarInt(0); // header tagged fields
        }

        writer.WriteInt32(ThrottleTimeMs);

        if (isFlexible)
        {
            writer.WriteVarInt(Results.Count + 1);
        }
        else
        {
            writer.WriteInt32(Results.Count);
        }

        foreach (var result in Results)
        {
            writer.WriteInt16((short)result.ErrorCode);
            if (isFlexible)
            {
                writer.WriteCompactString(result.ErrorMessage);
                writer.WriteVarInt(0); // tagged fields
            }
            else
            {
                writer.WriteString(result.ErrorMessage);
            }
        }
        if (isFlexible)
        {
            writer.WriteVarInt(0); // tagged fields
        }
    }
}

/// <summary>
/// Kafka DeleteAcls response
/// </summary>
public sealed class DeleteAclsResponse : KafkaResponse
{
    /// <summary>
    /// The duration in milliseconds for which the request was throttled due to a quota violation, or zero if the
    /// request did not violate any quota.
    /// </summary>
    public int ThrottleTimeMs { get; init; }

    /// <summary>The results for each filter.</summary>
    public required List<AclFilterResult> FilterResults { get; init; }

    /// <summary>A filter and its outcome, as the response carries it.</summary>
    public sealed class AclFilterResult
    {
        /// <summary>The error code, or 0 if there was no error.</summary>
        public ErrorCode ErrorCode { get; init; }

        /// <summary>What went wrong, or <c>null</c> if nothing did.</summary>
        public string? ErrorMessage { get; init; }

        /// <summary>The ACLs which matched this filter.</summary>
        public required List<MatchingAcl> MatchingAcls { get; init; }
    }

    /// <summary>An access control entry that matched, as the response carries it.</summary>
    public sealed class MatchingAcl
    {
        /// <summary>The error code, or 0 if there was no error.</summary>
        public ErrorCode ErrorCode { get; init; }

        /// <summary>What went wrong, or <c>null</c> if nothing did.</summary>
        public string? ErrorMessage { get; init; }

        /// <summary>The ACL resource type.</summary>
        public required AclResourceTypeFilter ResourceType { get; init; }

        /// <summary>The ACL resource name.</summary>
        public required string ResourceName { get; init; }

        /// <summary>The ACL resource pattern type.</summary>
        public required AclPatternTypeFilter PatternType { get; init; }

        /// <summary>The ACL principal.</summary>
        public required string Principal { get; init; }

        /// <summary>The ACL host.</summary>
        public required string Host { get; init; }

        /// <summary>The ACL operation.</summary>
        public required AclOperationFilter Operation { get; init; }

        /// <summary>The ACL permission type.</summary>
        public required AclPermissionTypeFilter PermissionType { get; init; }
    }

    /// <inheritdoc/>
    public override void WriteTo(KafkaProtocolWriter writer)
    {
        bool isFlexible = ApiVersion >= 2;

        // Response header
        writer.WriteInt32(CorrelationId);
        if (isFlexible)
        {
            writer.WriteVarInt(0); // header tagged fields
        }

        writer.WriteInt32(ThrottleTimeMs);

        if (isFlexible)
        {
            writer.WriteVarInt(FilterResults.Count + 1);
        }
        else
        {
            writer.WriteInt32(FilterResults.Count);
        }

        foreach (var result in FilterResults)
        {
            writer.WriteInt16((short)result.ErrorCode);
            if (isFlexible)
            {
                writer.WriteCompactString(result.ErrorMessage);
                writer.WriteVarInt(result.MatchingAcls.Count + 1);
            }
            else
            {
                writer.WriteString(result.ErrorMessage);
                writer.WriteInt32(result.MatchingAcls.Count);
            }

            foreach (var acl in result.MatchingAcls)
            {
                writer.WriteInt16((short)acl.ErrorCode);
                if (isFlexible)
                {
                    writer.WriteCompactString(acl.ErrorMessage);
                    writer.WriteInt8((sbyte)acl.ResourceType);
                    writer.WriteCompactString(acl.ResourceName);
                    writer.WriteInt8((sbyte)acl.PatternType);
                    writer.WriteCompactString(acl.Principal);
                    writer.WriteCompactString(acl.Host);
                }
                else
                {
                    writer.WriteString(acl.ErrorMessage);
                    writer.WriteInt8((sbyte)acl.ResourceType);
                    writer.WriteString(acl.ResourceName);
                    writer.WriteInt8((sbyte)acl.PatternType);
                    writer.WriteString(acl.Principal);
                    writer.WriteString(acl.Host);
                }
                writer.WriteInt8((sbyte)acl.Operation);
                writer.WriteInt8((sbyte)acl.PermissionType);
                if (isFlexible)
                {
                    writer.WriteVarInt(0); // tagged fields
                }
            }
            if (isFlexible)
            {
                writer.WriteVarInt(0); // tagged fields
            }
        }
        if (isFlexible)
        {
            writer.WriteVarInt(0); // tagged fields
        }
    }
}

#endregion

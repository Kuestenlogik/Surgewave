using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Security;
using Kuestenlogik.Surgewave.Protocol.Native.Payloads.Transactions;

namespace Kuestenlogik.Surgewave.Broker.Native.Access;

/// <summary>
/// The one gate in front of the handlers of the native protocol: it signs clients in and takes from every request the
/// right that the same request of the Kafka protocol takes.
/// </summary>
/// <remarks>
/// A request is carried out as a whole or not at all. What lists topics or groups is asked in full, and its handler leaves
/// out what the client may not see. An operation that is not known here takes <see cref="AclOperation.ClusterAction"/>.
/// </remarks>
/// <param name="authorizer">The ACLs; null where they are off, and everything is allowed.</param>
/// <param name="signIn">The users; null where the broker has none.</param>
/// <param name="signInRequired">Whether a client has to sign in before anything else.</param>
/// <param name="topicMade">Whether writing to the topic of this name would create it.</param>
internal sealed class NativeAuthorization(IAuthorizer? authorizer, ISaslSignIn? signIn, bool signInRequired, Func<string, bool> topicMade)
{
    /// <summary>Asks nobody for anything.</summary>
    public static NativeAuthorization None { get; } = new(null, null, signInRequired: false, _ => false);

    public static NativeAuthorization For(BrokerConfig config, IAuthorizer? authorizer, ISaslSignIn? signIn, LogManager topics) => new(
        config.Security.AclEnabled ? authorizer : null,
        config.Security.SaslEnabled ? signIn : null,
        config.Security is { SaslEnabled: true, AllowAnonymous: false },
        topic => config.AutoCreateTopics && topics.KnownTopic(topic) is null);

    public IAuthorizer? Authorizer => authorizer;

    /// <summary>Takes the next message of a client that signs in.</summary>
    /// <returns>Whether the sign-in is over, and what the client is told.</returns>
    public (bool Complete, ReadOnlyMemory<byte> ToClient) SignIn(NativeCaller caller, ReadOnlyMemory<byte> payload)
    {
        var request = AuthenticatePayload.Read(payload);
        if (signIn is null)
            throw new NativeRequestRefusedException(SurgewaveErrorCode.SecurityDisabled, "This broker has no users to sign in as");

        var exchange = caller.SignIn ?? signIn.Begin(request.Mechanism)
            ?? throw new NativeRequestRefusedException(SurgewaveErrorCode.AuthenticationFailed,
                $"The broker does not sign in with {request.Mechanism}, but with {string.Join(", ", signIn.Mechanisms)}");
        caller.SignIn = null;
        var step = exchange.Next(request.Message);
        if (step.Refusal is { } refusal)
            throw new NativeRequestRefusedException(SurgewaveErrorCode.AuthenticationFailed, refusal);
        if (step.User is null)
            caller.SignIn = exchange;
        else
            caller.User = step.User;
        return (step.User is not null, step.ToClient);
    }

    /// <summary>Throws <see cref="NativeRequestRefusedException"/> unless the client may make the request.</summary>
    public void Require(NativeCaller caller, SurgewaveOpCode operation, ReadOnlyMemory<byte> payload)
    {
        if (operation == SurgewaveOpCode.Ping)
            return;
        if (signInRequired && caller.User is null)
            throw new NativeRequestRefusedException(SurgewaveErrorCode.AuthenticationFailed, "Sign in first: this broker takes requests of its users only");
        if (authorizer is null)
            return;

        var reader = new SurgewavePayloadReader(payload.Span);
        switch (operation)
        {
            // Its own connection's subscriptions, what every client asks first, and lists, which leave out what it may not see.
            case SurgewaveOpCode.Unsubscribe or SurgewaveOpCode.StreamAck or SurgewaveOpCode.GetClusterInfo or SurgewaveOpCode.ListBrokers
                or SurgewaveOpCode.GetMetadata or SurgewaveOpCode.ListTopics or SurgewaveOpCode.ListGroups or SurgewaveOpCode.GetLagSummary
                or SurgewaveOpCode.ListTransactions or SurgewaveOpCode.KvListBuckets:
            // Schemas are for all who read and write. A transaction over several topics is asked for what it writes.
            case SurgewaveOpCode.ListSubjects or SurgewaveOpCode.GetSubjectVersions or SurgewaveOpCode.GetSchemaById
                or SurgewaveOpCode.GetSchemaByVersion or SurgewaveOpCode.GetSchemaTypes or SurgewaveOpCode.CheckCompatibility
                or SurgewaveOpCode.GetCompatibilityConfig:
            case SurgewaveOpCode.CrossTopicTxnBegin or SurgewaveOpCode.CrossTopicTxnCommit or SurgewaveOpCode.CrossTopicTxnAbort:
                break;

            // ── Records ──
            case SurgewaveOpCode.Produce or SurgewaveOpCode.ProduceBatch:
                RequireToWrite(caller, reader.ReadString());
                break;
            case SurgewaveOpCode.ProduceTransactional:
                caller.RequireTransactionalId(AclOperation.Write, reader.ReadString());
                reader.Skip(sizeof(long) + sizeof(short));
                RequireToWrite(caller, reader.ReadString());
                break;
            case SurgewaveOpCode.CrossTopicTxnAddWrite:
                reader.ReadString();
                RequireToWrite(caller, reader.ReadString());
                break;
            case SurgewaveOpCode.Fetch or SurgewaveOpCode.Nack:
                caller.RequireTopic(AclOperation.Read, reader.ReadString());
                break;
            case SurgewaveOpCode.Subscribe:
                reader.ReadString();
                caller.RequireTopic(AclOperation.Read, reader.ReadString());
                break;
            case SurgewaveOpCode.ListOffsets or SurgewaveOpCode.DescribeTopic:
                caller.RequireTopic(AclOperation.Describe, reader.ReadString());
                break;

            // ── Groups ──
            case SurgewaveOpCode.JoinGroup or SurgewaveOpCode.SyncGroup or SurgewaveOpCode.Heartbeat or SurgewaveOpCode.LeaveGroup:
                caller.RequireGroup(AclOperation.Read, reader.ReadString());
                break;
            case SurgewaveOpCode.CommitOffset:
                caller.RequireGroup(AclOperation.Read, reader.ReadString());
                reader.ReadString();
                reader.Skip(sizeof(int));
                caller.RequireTopic(AclOperation.Read, reader.ReadString());
                break;
            case SurgewaveOpCode.FetchOffset:
                caller.RequireGroup(AclOperation.Describe, reader.ReadString());
                caller.RequireTopic(AclOperation.Describe, reader.ReadString());
                break;
            case SurgewaveOpCode.DescribeGroup or SurgewaveOpCode.GetGroupLag:
                caller.RequireGroup(AclOperation.Describe, reader.ReadString());
                break;
            case SurgewaveOpCode.DeleteGroup:
                caller.RequireGroup(AclOperation.Delete, reader.ReadString());
                break;
            case SurgewaveOpCode.FindCoordinator:
                var key = reader.ReadString();
                if (reader.ReadUInt8() == 1)
                    caller.RequireTransactionalId(AclOperation.Describe, key);
                else
                    caller.RequireGroup(AclOperation.Describe, key);
                break;

            // ── Topics ──
            case SurgewaveOpCode.CreateTopic:
                caller.RequireToCreate(reader.ReadString());
                break;
            case SurgewaveOpCode.DeleteTopic or SurgewaveOpCode.DeleteRecords:
                caller.RequireTopic(AclOperation.Delete, reader.ReadString());
                break;
            case SurgewaveOpCode.CreatePartitions:
                caller.RequireTopic(AclOperation.Alter, reader.ReadString());
                break;
            case SurgewaveOpCode.DescribeConfig:
                caller.RequireTopic(AclOperation.DescribeConfigs, reader.ReadString());
                break;
            case SurgewaveOpCode.AlterConfig:
                caller.RequireTopic(AclOperation.AlterConfigs, reader.ReadString());
                break;

            // ── Transactions ──
            case SurgewaveOpCode.InitProducerId:
                if (reader.ReadString() is { Length: > 0 } transactionalId)
                    caller.RequireTransactionalId(AclOperation.Write, transactionalId);
                break;
            case SurgewaveOpCode.EndTxn:
                caller.RequireTransactionalId(AclOperation.Write, reader.ReadString());
                break;
            case SurgewaveOpCode.AddPartitionsToTxn:
                var partitions = AddPartitionsToTxnRequestPayload.Read(ref reader);
                caller.RequireTransactionalId(AclOperation.Write, partitions.TransactionalId);
                foreach (var topic in partitions.Topics.Keys)
                    caller.RequireTopic(AclOperation.Write, topic);
                break;
            case SurgewaveOpCode.AddOffsetsToTxn:
                var offsets = AddOffsetsToTxnRequestPayload.Read(ref reader);
                caller.RequireTransactionalId(AclOperation.Write, offsets.TransactionalId);
                caller.RequireGroup(AclOperation.Read, offsets.GroupId);
                break;
            case SurgewaveOpCode.TxnOffsetCommit:
                var commit = TxnOffsetCommitRequestPayload.Read(ref reader);
                caller.RequireTransactionalId(AclOperation.Write, commit.TransactionalId);
                caller.RequireGroup(AclOperation.Read, commit.GroupId);
                foreach (var topic in commit.Topics.Keys)
                    caller.RequireTopic(AclOperation.Read, topic);
                break;
            case SurgewaveOpCode.DescribeTransactions:
                foreach (var id in DescribeTransactionsRequestPayload.Read(ref reader).TransactionalIds)
                    caller.RequireTransactionalId(AclOperation.Describe, id);
                break;

            // ── Buckets and object stores: the topic that has their records ──
            case SurgewaveOpCode.KvGet or SurgewaveOpCode.KvListKeys or SurgewaveOpCode.KvHistory or SurgewaveOpCode.KvWatch:
                caller.RequireTopic(AclOperation.Read, BucketTopic(reader.ReadString()));
                break;
            case SurgewaveOpCode.KvPut or SurgewaveOpCode.KvDelete or SurgewaveOpCode.KvPurge:
                caller.RequireTopic(AclOperation.Write, BucketTopic(reader.ReadString()));
                break;
            case SurgewaveOpCode.KvCreateBucket:
                caller.RequireToCreate(BucketTopic(reader.ReadString()));
                break;
            case SurgewaveOpCode.KvDeleteBucket:
                caller.RequireTopic(AclOperation.Delete, BucketTopic(reader.ReadString()));
                break;
            case SurgewaveOpCode.ObjGetObject or SurgewaveOpCode.ObjListObjects or SurgewaveOpCode.ObjGetObjectInfo:
                caller.RequireTopic(AclOperation.Read, StoreTopic(reader.ReadString()));
                break;
            case SurgewaveOpCode.ObjPutObject or SurgewaveOpCode.ObjDeleteObject:
                caller.RequireTopic(AclOperation.Write, StoreTopic(reader.ReadString()));
                break;
            case SurgewaveOpCode.ObjCreateStore:
                caller.RequireToCreate(StoreTopic(reader.ReadString()));
                break;

            // ── Schemas: a subject is held against the rules for topics, so that a topic's prefix covers its subjects ──
            case SurgewaveOpCode.RegisterSchema:
                caller.RequireTopic(AclOperation.Write, reader.ReadString());
                break;
            case SurgewaveOpCode.DeleteSubject or SurgewaveOpCode.DeleteSchemaVersion:
                caller.RequireTopic(AclOperation.Delete, reader.ReadString());
                break;
            case SurgewaveOpCode.SetCompatibilityConfig:
                if (reader.ReadString() is { Length: > 0 } subject)
                    caller.RequireTopic(AclOperation.AlterConfigs, subject);
                else
                    caller.RequireCluster(AclOperation.AlterConfigs);
                break;

            default:
                caller.RequireCluster(OnCluster(operation));
                break;
        }
    }

    /// <summary>The right on the cluster an operation takes that is about no topic and no group.</summary>
    private static AclOperation OnCluster(SurgewaveOpCode operation) => operation switch
    {
        SurgewaveOpCode.DescribeAcls or SurgewaveOpCode.ListPartitionReassignments or SurgewaveOpCode.GetCompactionStatus
            or SurgewaveOpCode.VerifyLogIntegrity or SurgewaveOpCode.ListConnectors or SurgewaveOpCode.GetConnector
            or SurgewaveOpCode.GetConnectorStatus or SurgewaveOpCode.GetConnectorTasks or SurgewaveOpCode.ListConnectorPlugins
            or SurgewaveOpCode.SearchPlugins or SurgewaveOpCode.GetPlugin or SurgewaveOpCode.ListInstalledPlugins
            or SurgewaveOpCode.GetPluginDependencies
            => AclOperation.Describe,
        SurgewaveOpCode.CreateAcls or SurgewaveOpCode.DeleteAcls or SurgewaveOpCode.AlterPartitionReassignments
            or SurgewaveOpCode.TriggerLogCompaction or SurgewaveOpCode.ElectLeader or SurgewaveOpCode.CreateConnector
            or SurgewaveOpCode.DeleteConnector or SurgewaveOpCode.UpdateConnectorConfig or SurgewaveOpCode.RestartConnector
            or SurgewaveOpCode.PauseConnector or SurgewaveOpCode.ResumeConnector or SurgewaveOpCode.RestartConnectorTask
            or SurgewaveOpCode.InstallPlugin or SurgewaveOpCode.UninstallPlugin or SurgewaveOpCode.UploadPlugin
            => AclOperation.Alter,
        SurgewaveOpCode.DescribeBrokerConfig or SurgewaveOpCode.GetQuotaConfig or SurgewaveOpCode.DescribeClientQuotas
            or SurgewaveOpCode.ListClientQuotas or SurgewaveOpCode.GetConnectorConfig
            => AclOperation.DescribeConfigs,
        SurgewaveOpCode.AlterBrokerConfig or SurgewaveOpCode.SetQuotaConfig => AclOperation.AlterConfigs,
        _ => AclOperation.ClusterAction,
    };

    private void RequireToWrite(NativeCaller caller, string? topic)
    {
        caller.RequireTopic(AclOperation.Write, topic);
        if (topicMade(topic ?? ""))
            caller.RequireToCreate(topic);
    }

    /// <summary>The topic with the records of a bucket.</summary>
    public static string BucketTopic(string? bucket) => $"_kv_{bucket}";

    private static string StoreTopic(string? store) => BucketTopic($"_obj_{store}");
}

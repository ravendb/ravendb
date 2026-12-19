using System;
using System.Collections.Generic;
using Raven.Client.Documents.DataArchival;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.ETL.ElasticSearch;
using Raven.Client.Documents.Operations.ETL.OLAP;
using Raven.Client.Documents.Operations.ETL.Queue;
using Raven.Client.Documents.Operations.ETL.Snowflake;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Client.Documents.Operations.QueueSink;
using Raven.Client.Documents.Operations.Replication;
using Raven.Client.Documents.Subscriptions;
using Raven.Client.Extensions;
using Raven.Client.Http;
using Raven.Client.ServerWide.Operations;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Client.Documents.Operations.OngoingTasks
{
    /// <summary>
    /// Specifies ongoing task type.
    /// </summary>
    public enum OngoingTaskType
    {
        Replication,
        RavenEtl,
        SqlEtl,
        OlapEtl,
        ElasticSearchEtl,
        QueueEtl,
        SnowflakeEtl,
        Backup,
        Subscription,
        PullReplicationAsHub,
        PullReplicationAsSink,
        QueueSink,
        CdcSink,
        EmbeddingsGeneration,
        GenAi
    }

    public enum OngoingTaskState
    {
        None,
        Enabled,
        Disabled,
        PartiallyEnabled
    }

    public enum OngoingTaskConnectionStatus
    {
        None,
        Active,
        NotActive,
        Reconnect,
        NotOnThisNode
    }

    public abstract class OngoingTask : IDynamicJson // Common info for all tasks types - used for Ongoing Tasks List View in studio
    {
        public long TaskId { get; set; }
        public OngoingTaskType TaskType { get; protected internal set; }
        public NodeId ResponsibleNode { get; set; }
        public OngoingTaskState TaskState { get; set; }
        public OngoingTaskConnectionStatus TaskConnectionStatus { get; set; }
        public string TaskName { get; set; }
        public string Error { get; set; }
        public string MentorNode { get; set; }
        public bool PinToMentorNode { get; set; }

        public virtual DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(TaskId)] = TaskId,
                [nameof(TaskType)] = TaskType,
                [nameof(ResponsibleNode)] = ResponsibleNode?.ToJson(),
                [nameof(TaskState)] = TaskState,
                [nameof(TaskConnectionStatus)] = TaskConnectionStatus,
                [nameof(TaskName)] = TaskName,
                [nameof(MentorNode)] = MentorNode,
                [nameof(PinToMentorNode)] = PinToMentorNode,
                [nameof(Error)] = Error
            };
        }
    }

    public sealed class OngoingTaskSubscription : OngoingTask
    {
        public OngoingTaskSubscription()
        {
            TaskType = OngoingTaskType.Subscription;
        }

        public string Query { get; set; }
        public string SubscriptionName { get; set; }
        public long SubscriptionId { get; set; }
        public ArchivedDataProcessingBehavior? ArchivedDataProcessingBehavior { get; set; }
        public string ChangeVectorForNextBatchStartingPoint { get; set; }
        public Dictionary<string, string> ChangeVectorForNextBatchStartingPointPerShard { get; set; }
        public DateTime? LastBatchAckTime { get; set; }
        public bool Disabled { get; set; }
        public DateTime? LastClientConnectionTime { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();
            json[nameof(Query)] = Query;
            json[nameof(SubscriptionName)] = SubscriptionName;
            json[nameof(SubscriptionId)] = SubscriptionId;
            json[nameof(ArchivedDataProcessingBehavior)] = ArchivedDataProcessingBehavior;
            json[nameof(ChangeVectorForNextBatchStartingPoint)] = ChangeVectorForNextBatchStartingPoint;
            json[nameof(ChangeVectorForNextBatchStartingPointPerShard)] = ChangeVectorForNextBatchStartingPointPerShard?.ToJson();
            json[nameof(LastBatchAckTime)] = LastBatchAckTime;
            json[nameof(Disabled)] = Disabled;
            json[nameof(LastClientConnectionTime)] = LastClientConnectionTime;
            return json;
        }

        internal static OngoingTaskSubscription From(SubscriptionState state, OngoingTaskConnectionStatus connectionStatus, ClusterTopology clusterTopology, string responsibleNodeTag)
        {
            if (state == null)
                throw new ArgumentNullException(nameof(state));
            if (clusterTopology == null)
                throw new ArgumentNullException(nameof(clusterTopology));

            return new OngoingTaskSubscription
            {
                TaskName = state.SubscriptionName,
                TaskId = state.SubscriptionId,
                TaskState = state.Disabled ? OngoingTaskState.Disabled : OngoingTaskState.Enabled,
                Query = state.Query,
                ChangeVectorForNextBatchStartingPoint = state.ChangeVectorForNextBatchStartingPoint,
                ChangeVectorForNextBatchStartingPointPerShard = state.ShardingState?.ChangeVectorForNextBatchStartingPointPerShard,
                SubscriptionId = state.SubscriptionId,
                SubscriptionName = state.SubscriptionName,
                ArchivedDataProcessingBehavior = state.ArchivedDataProcessingBehavior,
                LastBatchAckTime = state.LastBatchAckTime,
                Disabled = state.Disabled,
                LastClientConnectionTime = state.LastClientConnectionTime,
                MentorNode = state.MentorNode,
                PinToMentorNode = state.PinToMentorNode,
                ResponsibleNode = new NodeId
                {
                    NodeTag = responsibleNodeTag,
                    NodeUrl = clusterTopology.GetUrlFromTag(responsibleNodeTag)
                },
                TaskConnectionStatus = connectionStatus
            };
        }
    }

    public sealed class OngoingTaskReplication : OngoingTask
    {
        public OngoingTaskReplication()
        {
            TaskType = OngoingTaskType.Replication;
        }

        public string FromToString { get; set; }
        public string DestinationUrl { get; set; }
        public string[] TopologyDiscoveryUrls { get; set; }
        public string DestinationDatabase { get; set; }
        public string ConnectionStringName { get; set; }
        public TimeSpan DelayReplicationFor { get; set; }
        public string LastAcceptedChangeVectorFromDestination { get; set; }
        public string SourceDatabaseChangeVector { get; set; }
        public long LastSentEtag { get; set; }
        public long LastDatabaseEtag { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();
            json[nameof(FromToString)] = FromToString;
            json[nameof(DestinationUrl)] = DestinationUrl;
            json[nameof(TopologyDiscoveryUrls)] = TopologyDiscoveryUrls;
            json[nameof(DestinationDatabase)] = DestinationDatabase;
            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(DelayReplicationFor)] = DelayReplicationFor;
            json[nameof(LastAcceptedChangeVectorFromDestination)] = LastAcceptedChangeVectorFromDestination;
            json[nameof(SourceDatabaseChangeVector)] = SourceDatabaseChangeVector;
            json[nameof(LastSentEtag)] = LastSentEtag;
            json[nameof(LastDatabaseEtag)] = LastDatabaseEtag;
            return json;
        }
    }

    public sealed class OngoingTaskPullReplicationAsHub : OngoingTask
    {
        public OngoingTaskPullReplicationAsHub()
        {
            TaskType = OngoingTaskType.PullReplicationAsHub;
        }

        public string FromToString { get; set; }
        public string DestinationUrl { get; set; }
        public string DestinationDatabase { get; set; }
        public TimeSpan DelayReplicationFor { get; set; }
        public string HandlerId { get; set; }
        public string LastAcceptedChangeVectorFromDestination { get; set; }
        public string SourceDatabaseChangeVector { get; set; }
        public long LastSentEtag { get; set; }
        public long LastDatabaseEtag { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();
            json[nameof(FromToString)] = FromToString;
            json[nameof(DestinationUrl)] = DestinationUrl;
            json[nameof(DestinationDatabase)] = DestinationDatabase;
            json[nameof(DelayReplicationFor)] = DelayReplicationFor;
            json[nameof(HandlerId)] = HandlerId;
            json[nameof(LastAcceptedChangeVectorFromDestination)] = LastAcceptedChangeVectorFromDestination;
            json[nameof(SourceDatabaseChangeVector)] = SourceDatabaseChangeVector;
            json[nameof(LastSentEtag)] = LastSentEtag;
            json[nameof(LastDatabaseEtag)] = LastDatabaseEtag;
            return json;
        }
    }

    public sealed class OngoingTaskPullReplicationAsSink : OngoingTask
    {
        public OngoingTaskPullReplicationAsSink()
        {
            TaskType = OngoingTaskType.PullReplicationAsSink;
        }

        public string HubName { get; set; }
        public PullReplicationMode Mode { get; set; }

        public string DestinationUrl { get; set; }
        public string[] TopologyDiscoveryUrls { get; set; }
        public string DestinationDatabase { get; set; }
        public string ConnectionStringName { get; set; }

        public string CertificatePublicKey { get; set; }

        public string AccessName { get; set; }
        public string[] AllowedHubToSinkPaths { get; set; }
        public string[] AllowedSinkToHubPaths { get; set; }

        public string HubCursor { get; set; }
        public string SinkCursor { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();
            json[nameof(DestinationUrl)] = DestinationUrl;
            json[nameof(TopologyDiscoveryUrls)] = TopologyDiscoveryUrls;
            json[nameof(DestinationDatabase)] = DestinationDatabase;
            json[nameof(HubName)] = HubName;
            json[nameof(Mode)] = Mode;
            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(CertificatePublicKey)] = CertificatePublicKey;
            json[nameof(AccessName)] = AccessName;
            json[nameof(AllowedHubToSinkPaths)] = AllowedHubToSinkPaths;
            json[nameof(AllowedSinkToHubPaths)] = AllowedSinkToHubPaths;
            json[nameof(MentorNode)] = MentorNode;
            json[nameof(PinToMentorNode)] = PinToMentorNode;
            json[nameof(HubCursor)] = HubCursor;
            json[nameof(SinkCursor)] = SinkCursor;
            return json;
        }
    }

    public sealed class OngoingTaskRavenEtl : OngoingTask
    {
        public OngoingTaskRavenEtl()
        {
            TaskType = OngoingTaskType.RavenEtl;
        }

        public string DestinationUrl { get; set; }
        public string DestinationDatabase { get; set; }
        public string ConnectionStringName { get; set; }
        public string[] TopologyDiscoveryUrls { get; set; }

        public RavenEtlConfiguration Configuration { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();
            json[nameof(DestinationUrl)] = DestinationUrl;
            json[nameof(DestinationDatabase)] = DestinationDatabase;
            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(TopologyDiscoveryUrls)] = TopologyDiscoveryUrls;
            json[nameof(Configuration)] = Configuration?.ToJson();

            return json;
        }
    }

    public sealed class OngoingTaskSqlEtl : OngoingTask
    {
        public OngoingTaskSqlEtl()
        {
            TaskType = OngoingTaskType.SqlEtl;
        }

        public string DestinationServer { get; set; }

        public string DestinationDatabase { get; set; }

        public string ConnectionStringName { get; set; }

        public bool ConnectionStringDefined { get; set; }

        public SqlEtlConfiguration Configuration { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();

            json[nameof(DestinationServer)] = DestinationServer;
            json[nameof(DestinationDatabase)] = DestinationDatabase;
            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(ConnectionStringDefined)] = ConnectionStringDefined;
            json[nameof(Configuration)] = Configuration?.ToJson();

            return json;
        }
    }

    public sealed class OngoingTaskOlapEtl : OngoingTask
    {
        public OngoingTaskOlapEtl()
        {
            TaskType = OngoingTaskType.OlapEtl;
        }

        public string ConnectionStringName { get; set; }
        public string Destination { get; set; }
        public OlapEtlConfiguration Configuration { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();

            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(Destination)] = Destination;
            json[nameof(Configuration)] = Configuration?.ToJson();

            return json;
        }
    }

    public sealed class OngoingTaskElasticSearchEtl : OngoingTask
    {
        public OngoingTaskElasticSearchEtl()
        {
            TaskType = OngoingTaskType.ElasticSearchEtl;
        }

        public string ConnectionStringName { get; set; }
        public string[] NodesUrls { get; set; }

        public ElasticSearchEtlConfiguration Configuration { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();

            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(NodesUrls)] = NodesUrls;
            json[nameof(Configuration)] = Configuration?.ToJson();

            return json;
        }
    }

    public sealed class OngoingTaskQueueEtl : OngoingTask
    {
        public OngoingTaskQueueEtl()
        {
            TaskType = OngoingTaskType.QueueEtl;
        }

        public QueueBrokerType BrokerType { get; set; }
        public string ConnectionStringName { get; set; }
        public string Url { get; set; }

        public QueueEtlConfiguration Configuration { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();

            json[nameof(BrokerType)] = BrokerType;
            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(Url)] = Url;
            json[nameof(Configuration)] = Configuration?.ToJson();

            return json;
        }
    }
    
    
    public sealed class OngoingTaskSnowflakeEtl : OngoingTask
    {
        public OngoingTaskSnowflakeEtl()
        {
            TaskType = OngoingTaskType.SnowflakeEtl;
        }

        public string ConnectionStringName { get; set; }
        
        public string ConnectionString { get; set; }

        public SnowflakeEtlConfiguration Configuration { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();

            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(ConnectionString)] = ConnectionString;
            json[nameof(Configuration)] = Configuration?.ToJson();

            return json;
        }
    }

    public sealed class EmbeddingsGeneration : OngoingTask
    {
        public EmbeddingsGeneration()
        {
            TaskType = OngoingTaskType.EmbeddingsGeneration;
        }

        public string ConnectionStringName { get; set; }

        public EmbeddingsGenerationConfiguration Configuration { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();
            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(Configuration)] = Configuration?.ToJson();
            return json;
        }
    }

    public sealed class GenAi : OngoingTask
    {
        public GenAi()
        {
            TaskType = OngoingTaskType.GenAi;
        }

        public string ConnectionStringName { get; set; }

        public GenAiConfiguration Configuration { get; set; }

        public string ChangeVector { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();
            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(Configuration)] = Configuration?.ToJson();
            json[nameof(ChangeVector)] = ChangeVector;
            return json;
        }
    }

    public sealed class OngoingTaskBackup : OngoingTask
    {
        public BackupType BackupType { get; set; }
        public List<string> BackupDestinations { get; set; }
        public DateTime? LastFullBackup { get; set; }
        public DateTime? LastIncrementalBackup { get; set; }
        public RunningBackup OnGoingBackup { get; set; }
        public NextBackup NextBackup { get; set; }
        public RetentionPolicy RetentionPolicy { get; set; }
        public bool IsEncrypted { get; set; }
        public string LastExecutingNodeTag { get; set; }
        public string FullBackupFrequency { get; set; }
        public string IncrementalBackupFrequency { get; set; }
        public BackupUploadMode BackupUploadMode { get; set; }
        public bool HasCloudBackup { get; set; }
        public OngoingTaskBackup()
        {
            TaskType = OngoingTaskType.Backup;
        }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();
            json[nameof(BackupType)] = BackupType;
            json[nameof(BackupDestinations)] = new DynamicJsonArray(BackupDestinations);
            json[nameof(LastFullBackup)] = LastFullBackup;
            json[nameof(LastIncrementalBackup)] = LastIncrementalBackup;
            json[nameof(OnGoingBackup)] = OnGoingBackup?.ToJson();
            json[nameof(NextBackup)] = NextBackup?.ToJson();
            json[nameof(RetentionPolicy)] = RetentionPolicy?.ToJson();
            json[nameof(IsEncrypted)] = IsEncrypted;
            json[nameof(LastExecutingNodeTag)] = LastExecutingNodeTag;
            json[nameof(FullBackupFrequency)] = FullBackupFrequency;
            json[nameof(IncrementalBackupFrequency)] = IncrementalBackupFrequency;
            json[nameof(BackupUploadMode)] = BackupUploadMode;
            json[nameof(HasCloudBackup)] = HasCloudBackup;
            return json;
        }

        public override string ToString()
        {
            using (var ctx = JsonOperationContext.ShortTermSingleUse())
            {
                return ctx.ReadObject(ToJson(), "ongoing-task-backup").ToString();
            }
        }
    }

    public sealed class ModifyOngoingTaskResult
    {
        public long TaskId { get; set; }
        public long RaftCommandIndex;
        public string ResponsibleNode;
    }

    public sealed class NextBackup : IDynamicJson
    {
        public TimeSpan TimeSpan { get; set; }

        public DateTime DateTime { get; set; }

        public bool IsFull { get; set; }

        public DateTime? OriginalBackupTime { get; set; }

        internal long TaskId { get; set; }

        public DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(TimeSpan)] = TimeSpan,
                [nameof(DateTime)] = DateTime,
                [nameof(IsFull)] = IsFull,
                [nameof(OriginalBackupTime)] = OriginalBackupTime
            };
        }
    }

    public sealed class RunningBackup : IDynamicJson
    {
        public DateTime? StartTime { get; set; }

        public bool IsFull { get; set; }

        public long RunningBackupTaskId { get; set; }

        public DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(StartTime)] = StartTime,
                [nameof(IsFull)] = IsFull,
                [nameof(RunningBackupTaskId)] = RunningBackupTaskId
            };
        }
    }
    
    public class OngoingTaskQueueSink : OngoingTask
    {
        public OngoingTaskQueueSink()
        {
            TaskType = OngoingTaskType.QueueSink;
        }

        public QueueSinkConfiguration Configuration { get; set; }

        public QueueBrokerType BrokerType { get; set; }

        public string ConnectionStringName { get; set; }

        public string Url { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();

            json[nameof(BrokerType)] = BrokerType;
            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(Url)] = Url;
            json[nameof(Configuration)] = Configuration?.ToJson();

            return json;
        }
    }

    public class OngoingTaskCdcSink : OngoingTask
    {
        public OngoingTaskCdcSink()
        {
            TaskType = OngoingTaskType.CdcSink;
        }

        public CdcSink.CdcSinkConfiguration Configuration { get; set; }

        public string ConnectionStringName { get; set; }

        public string FactoryName { get; set; }

        /// <summary>
        /// UTC time of the last successfully completed batch. Null if no batch has completed yet.
        /// </summary>
        public DateTime? LastBatchTime { get; set; }

        /// <summary>
        /// The last successfully persisted checkpoint (LSN/GTID).
        /// </summary>
        public string LastCheckpoint { get; set; }

        /// <summary>
        /// Seconds since the last successful batch. Null if no batch has completed yet.
        /// Provides a simple lag indicator for the dashboard.
        /// </summary>
        public double? SecondsSinceLastBatch { get; set; }

        /// <summary>
        /// UTC time of the last activity from the source — poll iteration (SQL Server),
        /// replication message (PostgreSQL), or binlog event (MySQL).
        /// Null before the first activity. When this is recent but LastBatchTime is old,
        /// it means the source connection is alive but there are no changes. When both
        /// are stale, the connection may be dead.
        /// </summary>
        public DateTime? LastActivityTime { get; set; }

        /// <summary>
        /// Seconds since the last source activity. When this exceeds the expected
        /// heartbeat/poll interval significantly, the connection may be dead.
        /// </summary>
        public double? SecondsSinceLastActivity { get; set; }

        /// <summary>
        /// Null when healthy. Contains a diagnostic message when the process
        /// detects a problem (fallback mode, stale connection, etc.).
        /// </summary>
        public string HealthIssue { get; set; }

        public override DynamicJsonValue ToJson()
        {
            var json = base.ToJson();

            json[nameof(ConnectionStringName)] = ConnectionStringName;
            json[nameof(FactoryName)] = FactoryName;
            json[nameof(Configuration)] = Configuration?.ToJson();
            json[nameof(LastBatchTime)] = LastBatchTime;
            json[nameof(LastCheckpoint)] = LastCheckpoint;
            json[nameof(SecondsSinceLastBatch)] = SecondsSinceLastBatch;
            json[nameof(LastActivityTime)] = LastActivityTime;
            json[nameof(SecondsSinceLastActivity)] = SecondsSinceLastActivity;
            json[nameof(HealthIssue)] = HealthIssue;

            return json;
        }
    }
}

using System;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Attachments;
using Raven.Client.Documents.Changes;
using Raven.Client.Documents.Commands;
using Raven.Client.Documents.Commands.Batches;
using Raven.Client.Documents.Identity;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.TimeSeries;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Operations.Attachments;
using Raven.Client.Documents.Operations.Attachments.Remote;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.Backups.Sharding;
using Raven.Client.Documents.Operations.Configuration;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.Counters;
using Raven.Client.Documents.Operations.DataArchival;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.ETL.ElasticSearch;
using Raven.Client.Documents.Operations.ETL.OLAP;
using Raven.Client.Documents.Operations.ETL.Queue;
using Raven.Client.Documents.Operations.ETL.Snowflake;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Client.Documents.Operations.Expiration;
using Raven.Client.Documents.Operations.Integrations.PostgreSQL;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.CdcSink.Schema;
using Raven.Client.Documents.Operations.CdcSink.Test;
using Raven.Client.Documents.Operations.QueueSink;
using Raven.Client.Documents.Operations.Refresh;
using Raven.Client.Documents.Operations.Replication;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Client.Documents.Operations.SchemaValidation;
using Raven.Client.Documents.Operations.TimeSeries;
using Raven.Client.Documents.Operations.TransactionsRecording;
using Raven.Client.Documents.Queries;
using Raven.Client.Documents.Queries.TimeSeries;
using Raven.Client.Documents.Session.Operations;
using Raven.Client.Documents.Session.TimeSeries;
using Raven.Client.Documents.Smuggler;
using Raven.Client.Documents.Subscriptions;
using Raven.Client.Exceptions;
using Raven.Client.Http;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Commands;
using Raven.Client.ServerWide.Operations;
using Raven.Client.ServerWide.Operations.Configuration;
using Raven.Client.ServerWide.Operations.ConnectionStrings;
using Raven.Client.ServerWide.Operations.DocumentsCompression;
using Raven.Client.ServerWide.Operations.Logs;
using Raven.Client.ServerWide.Operations.OngoingTasks;
using Raven.Client.ServerWide.Operations.TrafficWatch;
using Raven.Client.ServerWide.Sharding;
using Raven.Client.ServerWide.Tcp;
using Sparrow.Json;

namespace Raven.Client.Json.Serialization
{
    internal sealed partial class JsonDeserializationClient
    {
        [JsonDeserializer]
        public static partial IsDatabaseLoadedCommand.CommandResult IsDatabaseLoadedCommandResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetConflictsResult.Conflict DocumentConflict(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetConflictsResult GetConflictsResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetDocumentsResult GetDocumentsResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ConditionalGetResult ConditionalGetResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial PutResult PutResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AttachmentDetails AttachmentDetails(BlittableJsonReaderObject json);
      
        [JsonDeserializer]
        public static partial RemoteAttachmentParameters RemoteAttachmentParameters(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AttachmentName AttachmentName(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial QueryResult QueryResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial ChangesSupportedFeatures ChangesSupportedFeatures(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial Topology Topology(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ClusterTopologyResponse ClusterTopology(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial NodeInfo NodeInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TcpConnectionHeaderMessage TcpConnectionHeaderMessage(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TcpConnectionHeaderResponse TcpConnectionHeaderResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial DatabasePutResult DatabasePutResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ModifyDatabaseTopologyResult ModifyDatabaseTopologyResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetLogsConfigurationResult GetLogsConfigurationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ModifyOngoingTaskResult ModifyOngoingTaskResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OngoingTaskSubscription GetOngoingTaskSubscriptionResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OngoingTaskPullReplicationAsSink OngoingTaskPullReplicationAsSinkResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OngoingTaskPullReplicationAsHub OngoingTaskPullReplicationAsHubResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial PullReplicationDefinitionAndCurrentConnections PullReplicationDefinitionAndCurrentConnectionsResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OngoingTaskReplication GetOngoingTaskReplicationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OngoingTaskRavenEtl GetOngoingTaskRavenEtlResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OngoingTaskOlapEtl GetOngoingTaskOlapEtlResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial OngoingTaskElasticSearchEtl GetOngoingTaskElasticSearchEtlResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial OngoingTaskQueueEtl GetOngoingTaskQueueEtlResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial OngoingTaskSnowflakeEtl GetOngoingTaskSnowflakeEtlResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OngoingTaskBackup GetOngoingTaskBackupResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OngoingTaskSqlEtl GetOngoingTaskSqlEtlResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ModifySolverResult ModifySolverResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ModifyOrchestratorTopologyResult ModifyOrchestratorTopologyResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial AddDatabaseShardResult AddDatabaseShardResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial DisableDatabaseToggleResult DisableResourceToggleResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial BlittableArrayResult BlittableArrayResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial BatchCommandResult BatchCommandResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial DatabaseStatistics GetStatisticsResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial EssentialDatabaseStatistics GetEssentialDatabaseStatistics(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial DetailedDatabaseStatistics GetDetailedStatisticsResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TimeSeriesStatistics GetTimeSeriesStatisticsResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OperationIdResult OperationIdResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial ReplayTxOperationResult GetReplayTrxOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial HiLoResult HiLoResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TcpConnectionInfo TcpConnectionInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SubscriptionConnectionServerMessage SubscriptionNextObjectResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial CreateSubscriptionResult CreateSubscriptionResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial UpdateSubscriptionResult UpdateSubscriptionResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetSubscriptionsResult GetSubscriptionsResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TermsQueryResult TermsQueryResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial IndexingStatus IndexingStatus(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetIndexesResponse GetIndexesResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetIndexNamesResponse GetIndexNamesResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetIndexStatisticsResponse GetIndexStatisticsResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial PutIndexesResponse PutIndexesResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial IndexErrors IndexErrors(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial PatchResult PatchResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial JsonPatchResult JsonPatchResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetCertificatesResponse GetCertificatesResponse(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial GetCertificatesMetadataResponse GetCertificatesMetadataResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial BuildNumber BuildNumber(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SubscriptionState SubscriptionState(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial CountersDetail CountersDetail(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TimeSeriesEntry TimeSeriesValue(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TimeSeriesDetails TimeSeriesDetails(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GetMultipleTimeSeriesRangesCommand.Response TimeSeriesRangesResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GetMultipleTimeSeriesRangesCommand.RequestBody TimeSeriesRangesRequestBody(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ExceptionDispatcher.ExceptionSchema ExceptionSchema(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial DeleteDatabaseResult DeleteDatabaseResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ConfigureExpirationOperationResult ConfigureExpirationOperationResult(BlittableJsonReaderObject json);
     
        [JsonDeserializer]
        internal static partial ConfigureRemoteAttachmentsOperationResult ConfigureRemoteAttachmentsOperationResult(BlittableJsonReaderObject json);
        [JsonDeserializer]
        internal static partial RemoteAttachmentsConfiguration RemoteAttachmentsConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ConfigureRevisionsBinCleanerOperationResult ConfigureRevisionsBinCleanerOperationResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial ConfigureDataArchivalOperationResult ConfigureDataArchivalOperationResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial ConfigureSchemaValidationOperationResult ConfigureSchemaValidationOperationResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial StartValidateSchemaOperationResult StartValidateSchemaOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial DocumentCompressionConfigurationResult DocumentCompressionConfigurationOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ConfigureRevisionsForConflictsResult ConfigRevisionsOnConflictOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ConfigureRefreshOperationResult ConfigureRefreshOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial UpdatePeriodicBackupOperationResult ConfigurePeriodicBackupOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial StartBackupOperationResult BackupDatabaseNowResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GetPeriodicBackupStatusOperationResult GetPeriodicBackupStatusOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GetShardedPeriodicBackupStatusOperationResult GetShardedPeriodicBackupStatusOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial PeriodicBackupStatus PeriodicBackupStatus(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ConfigureRevisionsOperationResult ConfigureRevisionsOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ConfigureTimeSeriesOperationResult ConfigureTimeSeriesOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ExternalReplication ExternalReplication(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial PullReplicationAsSink PullReplicationAsSink(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ReplicationHubAccess ReplicationHubAccess(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial PullReplicationDefinition PullReplicationDefinition(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial AddEtlOperationResult AddEtlOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial AddEmbeddingsGenerationOperationResult AddEmbeddingsGenerationOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial AddGenAiOperationResult AddGenAiOperationResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial AddQueueSinkOperationResult AddQueueSinkOperationResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial ReplicationHubAccessResult ReplicationHubAccessResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial UpdateEtlOperationResult UpdateEtlOperationResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial UpdateQueueSinkOperationResult UpdateQueueSinkOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial AddCdcSinkOperationResult AddCdcSinkOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial TestCdcSinkMappingResult TestCdcSinkMappingResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial TestCdcSinkMappingRequest TestCdcSinkMappingRequest(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial CdcTestRequest CdcTestRequest(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial CdcTestResult CdcTestResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial CdcSinkSourceSchema CdcSinkSourceSchema(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial CdcSinkSchemaRequest CdcSinkSchemaRequest(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial UpdateCdcSinkOperationResult UpdateCdcSinkOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial CdcSinkProcessState CdcSinkProcessState(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial EtlProcessState EtlProcessState(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial QueueSinkProcessState QueueSinkProcessState(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial PutConnectionStringResult PutConnectionStringResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial RemoveConnectionStringResult RemoveConnectionStringResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GetConnectionStringsResult GetConnectionStringsResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial SmugglerResult SmugglerResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ClientConfiguration ClientConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial StudioConfiguration StudioConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ServerWideStudioConfiguration ServerWideStudioConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial PutServerWideBackupConfigurationResponse PutServerWideBackupConfigurationResponse(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial ServerWideExternalReplicationResponse PutServerWideConfigurationResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial PutServerWideConnectionStringResult PutServerWideConnectionStringResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial RemoveServerWideConnectionStringResult RemoveServerWideConnectionStringResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GetServerWideBackupConfigurationsResponse GetServerWideBackupConfigurationsResponse(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial GetServerWideExternalReplicationsResponse GetServerWideExternalReplicationsResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GetClientConfigurationOperation.Result ClientConfigurationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ConflictSolver ConflictSolverConfiguration(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial S3Settings S3Settings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GlacierSettings GlacierSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial AzureSettings AzureSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GoogleCloudSettings GoogleCloudSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial FtpSettings FtpSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ClaimDomainResult ClaimDomainResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ForceRenewResult ForceRenewResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial CounterBatch CounterBatch(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial IndexDefinition IndexDefinition(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial TimeSeriesIndexDefinition TimeSeriesIndexDefinition(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial TimeSeriesRangeResult<TimeSeriesEntry> TimeSeriesRangeResult(BlittableJsonReaderObject json);

        // Typed time series are generic in the user's own values class. Every member of that type is ignored, so the entries are
        // created as the type the caller asks for and filled as their base type, and PostDeserialization sets the values from them.

        [JsonDeserializer]
        private static partial void FillTimeSeriesEntry(BlittableJsonReaderObject json, TimeSeriesEntry entry);

        [JsonDeserializer]
        private static partial void FillTimeSeriesRangeAggregation(BlittableJsonReaderObject json, TimeSeriesRangeAggregation aggregation);

        [JsonDeserializer]
        private static partial void FillTimeSeriesRangeResult(BlittableJsonReaderObject json, TimeSeriesRangeResult result);

        internal static TEntry ReadTimeSeriesEntry<TEntry>(BlittableJsonReaderObject json) where TEntry : ITimeSeriesQueryStreamEntry
        {
            // The callers cannot require new(), and the parameterless constructor of TimeSeriesRollupEntry<TValues> is internal.
            TEntry entry = (TEntry)Activator.CreateInstance(typeof(TEntry), nonPublic: true);
            switch (entry)
            {
                case TimeSeriesEntry timeSeriesEntry:
                    FillTimeSeriesEntry(json, timeSeriesEntry);
                    break;
                case TimeSeriesRangeAggregation aggregation:
                    FillTimeSeriesRangeAggregation(json, aggregation);
                    break;
                default:
                    throw new NotSupportedException($"Cannot read '{typeof(TEntry)}': time series entries are read as a TimeSeriesEntry or a TimeSeriesRangeAggregation.");
            }

            (entry as IPostJsonDeserialization)?.PostDeserialization();
            return entry;
        }

        internal static TimeSeriesRangeResult<TEntry> ReadTimeSeriesRangeResult<TEntry>(BlittableJsonReaderObject json) where TEntry : TimeSeriesEntry
        {
            TimeSeriesRangeResult<TEntry> result = new TimeSeriesRangeResult<TEntry>();
            FillTimeSeriesRangeResult(json, result);
            result.Entries = JsonDeserializationBase.ToArray(json, nameof(TimeSeriesRangeResult<TEntry>.Entries), ReadTimeSeriesEntry<TEntry>);
            ((IPostJsonDeserialization)result).PostDeserialization();
            return result;
        }

        [JsonDeserializer]
        internal static partial GetRevisionsCountOperation.DocumentRevisionsCount DocumentRevisionsCount(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial DatabaseSettings DatabaseSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial SchemaValidationConfiguration SchemaValidationConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial PutTrafficWatchConfigurationOperation.Parameters GetTrafficWatchConfigurationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial ConfigurePostgreSqlOperationResult ConfigurePostgreSqlOperationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial PeriodicBackupConfiguration PeriodicBackupConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ElasticSearchEtlConfiguration ElasticSearchEtlConfiguration(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial OlapEtlConfiguration OlapEtlConfiguration(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial QueueEtlConfiguration QueueEtlConfiguration(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial RavenEtlConfiguration RavenEtlConfiguration(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial SqlEtlConfiguration SqlEtlConfiguration(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial SnowflakeEtlConfiguration SnowflakeEtlConfiguration(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial EmbeddingsGenerationConfiguration EmbeddingsGenerationConfiguration(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial GenAiConfiguration AiGenConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ElasticSearchConnectionString ElasticSearchConnectionString(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SqlConnectionString SqlConnectionString(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial RavenConnectionString RavenConnectionString(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial QueueConnectionString QueueConnectionString(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OlapConnectionString OlapConnectionString(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial SnowflakeConnectionString SnowflakeConnectionString(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial AiConnectionString AiConnectionString(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OngoingTaskQueueSink GetOngoingTaskQueueSinkResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OngoingTaskCdcSink GetOngoingTaskCdcSinkResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial DeleteRevisionsOperation.Result DeleteRevisionsResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial EmbeddingsGeneration GetOngoingTaskEmbeddingsGenerationResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GenAi GetOngoingTaskGenAiResult(BlittableJsonReaderObject json);
        [JsonDeserializer]
        public static partial AiAgentConfiguration AiAgentConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetAiAgentsResponse GetAiAgentsResponse(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial AiAgentConfigurationResult AiAgentConfigurationResult(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial AiUsage AiUsage(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AiAgentActionRequest ActionRequest(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AiAgentActionResponse ActionResponse(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial AiAgentArtificialActionResponse AiAgentArtificialAction(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AiConversationCreationOptions ConversationCreationOptions(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AiConversationMessagesResult AiConversationMessagesResult(BlittableJsonReaderObject json);
    }
}

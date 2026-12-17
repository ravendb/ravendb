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
        [BlittableJsonDeserializer]
        public static partial IsDatabaseLoadedCommand.CommandResult IsDatabaseLoadedCommandResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial GetConflictsResult.Conflict DocumentConflict(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial GetConflictsResult GetConflictsResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial GetDocumentsResult GetDocumentsResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ConditionalGetResult ConditionalGetResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PutResult PutResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial AttachmentDetails AttachmentDetails(BlittableJsonReaderObject json);
      
        [BlittableJsonDeserializer]
        public static partial RemoteAttachmentParameters RemoteAttachmentParameters(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial AttachmentName AttachmentName(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial QueryResult QueryResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial ChangesSupportedFeatures ChangesSupportedFeatures(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial Topology Topology(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ClusterTopologyResponse ClusterTopology(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial NodeInfo NodeInfo(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial TcpConnectionHeaderMessage TcpConnectionHeaderMessage(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial TcpConnectionHeaderResponse TcpConnectionHeaderResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial DatabasePutResult DatabasePutResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ModifyDatabaseTopologyResult ModifyDatabaseTopologyResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial GetLogsConfigurationResult GetLogsConfigurationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ModifyOngoingTaskResult ModifyOngoingTaskResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OngoingTaskSubscription GetOngoingTaskSubscriptionResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OngoingTaskPullReplicationAsSink OngoingTaskPullReplicationAsSinkResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OngoingTaskPullReplicationAsHub OngoingTaskPullReplicationAsHubResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PullReplicationDefinitionAndCurrentConnections PullReplicationDefinitionAndCurrentConnectionsResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OngoingTaskReplication GetOngoingTaskReplicationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OngoingTaskRavenEtl GetOngoingTaskRavenEtlResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OngoingTaskOlapEtl GetOngoingTaskOlapEtlResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial OngoingTaskElasticSearchEtl GetOngoingTaskElasticSearchEtlResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial OngoingTaskQueueEtl GetOngoingTaskQueueEtlResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial OngoingTaskSnowflakeEtl GetOngoingTaskSnowflakeEtlResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OngoingTaskBackup GetOngoingTaskBackupResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OngoingTaskSqlEtl GetOngoingTaskSqlEtlResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ModifySolverResult ModifySolverResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ModifyOrchestratorTopologyResult ModifyOrchestratorTopologyResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial AddDatabaseShardResult AddDatabaseShardResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial DisableDatabaseToggleResult DisableResourceToggleResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial BlittableArrayResult BlittableArrayResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial BatchCommandResult BatchCommandResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial DatabaseStatistics GetStatisticsResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial EssentialDatabaseStatistics GetEssentialDatabaseStatistics(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial DetailedDatabaseStatistics GetDetailedStatisticsResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial TimeSeriesStatistics GetTimeSeriesStatisticsResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OperationIdResult OperationIdResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial ReplayTxOperationResult GetReplayTrxOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial HiLoResult HiLoResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial TcpConnectionInfo TcpConnectionInfo(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial SubscriptionConnectionServerMessage SubscriptionNextObjectResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial CreateSubscriptionResult CreateSubscriptionResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial UpdateSubscriptionResult UpdateSubscriptionResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial GetSubscriptionsResult GetSubscriptionsResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial TermsQueryResult TermsQueryResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial IndexingStatus IndexingStatus(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial GetIndexesResponse GetIndexesResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial GetIndexNamesResponse GetIndexNamesResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial GetIndexStatisticsResponse GetIndexStatisticsResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PutIndexesResponse PutIndexesResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial IndexErrors IndexErrors(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PatchResult PatchResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial JsonPatchResult JsonPatchResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial GetCertificatesResponse GetCertificatesResponse(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial GetCertificatesMetadataResponse GetCertificatesMetadataResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial BuildNumber BuildNumber(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial SubscriptionState SubscriptionState(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial CountersDetail CountersDetail(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial TimeSeriesEntry TimeSeriesValue(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial TimeSeriesDetails TimeSeriesDetails(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial GetMultipleTimeSeriesRangesCommand.Response TimeSeriesRangesResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial GetMultipleTimeSeriesRangesCommand.RequestBody TimeSeriesRangesRequestBody(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ExceptionDispatcher.ExceptionSchema ExceptionSchema(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial DeleteDatabaseResult DeleteDatabaseResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ConfigureExpirationOperationResult ConfigureExpirationOperationResult(BlittableJsonReaderObject json);
     
        [BlittableJsonDeserializer]
        internal static partial ConfigureRemoteAttachmentsOperationResult ConfigureRemoteAttachmentsOperationResult(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        internal static partial RemoteAttachmentsConfiguration RemoteAttachmentsConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ConfigureRevisionsBinCleanerOperationResult ConfigureRevisionsBinCleanerOperationResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial ConfigureDataArchivalOperationResult ConfigureDataArchivalOperationResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial ConfigureSchemaValidationOperationResult ConfigureSchemaValidationOperationResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial StartValidateSchemaOperationResult StartValidateSchemaOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial DocumentCompressionConfigurationResult DocumentCompressionConfigurationOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ConfigureRevisionsForConflictsResult ConfigRevisionsOnConflictOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ConfigureRefreshOperationResult ConfigureRefreshOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial UpdatePeriodicBackupOperationResult ConfigurePeriodicBackupOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial StartBackupOperationResult BackupDatabaseNowResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial GetPeriodicBackupStatusOperationResult GetPeriodicBackupStatusOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial GetShardedPeriodicBackupStatusOperationResult GetShardedPeriodicBackupStatusOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial PeriodicBackupStatus PeriodicBackupStatus(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ConfigureRevisionsOperationResult ConfigureRevisionsOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ConfigureTimeSeriesOperationResult ConfigureTimeSeriesOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ExternalReplication ExternalReplication(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial PullReplicationAsSink PullReplicationAsSink(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ReplicationHubAccess ReplicationHubAccess(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial PullReplicationDefinition PullReplicationDefinition(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial AddEtlOperationResult AddEtlOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial AddEmbeddingsGenerationOperationResult AddEmbeddingsGenerationOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial AddGenAiOperationResult AddGenAiOperationResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial AddQueueSinkOperationResult AddQueueSinkOperationResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial ReplicationHubAccessResult ReplicationHubAccessResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial UpdateEtlOperationResult UpdateEtlOperationResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial UpdateQueueSinkOperationResult UpdateQueueSinkOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial AddCdcSinkOperationResult AddCdcSinkOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial TestCdcSinkMappingResult TestCdcSinkMappingResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial TestCdcSinkMappingRequest TestCdcSinkMappingRequest(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial CdcTestRequest CdcTestRequest(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial CdcTestResult CdcTestResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial CdcSinkSourceSchema CdcSinkSourceSchema(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial CdcSinkSchemaRequest CdcSinkSchemaRequest(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial UpdateCdcSinkOperationResult UpdateCdcSinkOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial CdcSinkProcessState CdcSinkProcessState(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial EtlProcessState EtlProcessState(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial QueueSinkProcessState QueueSinkProcessState(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial PutConnectionStringResult PutConnectionStringResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial RemoveConnectionStringResult RemoveConnectionStringResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial GetConnectionStringsResult GetConnectionStringsResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial SmugglerResult SmugglerResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ClientConfiguration ClientConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial StudioConfiguration StudioConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ServerWideStudioConfiguration ServerWideStudioConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial PutServerWideBackupConfigurationResponse PutServerWideBackupConfigurationResponse(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial ServerWideExternalReplicationResponse PutServerWideConfigurationResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial PutServerWideConnectionStringResult PutServerWideConnectionStringResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial RemoveServerWideConnectionStringResult RemoveServerWideConnectionStringResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial GetServerWideBackupConfigurationsResponse GetServerWideBackupConfigurationsResponse(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial GetServerWideExternalReplicationsResponse GetServerWideExternalReplicationsResponse(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial GetClientConfigurationOperation.Result ClientConfigurationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ConflictSolver ConflictSolverConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        internal static partial S3Settings S3Settings(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial GlacierSettings GlacierSettings(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial AzureSettings AzureSettings(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial GoogleCloudSettings GoogleCloudSettings(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial FtpSettings FtpSettings(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ClaimDomainResult ClaimDomainResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ForceRenewResult ForceRenewResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial CounterBatch CounterBatch(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial IndexDefinition IndexDefinition(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial TimeSeriesIndexDefinition TimeSeriesIndexDefinition(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial TimeSeriesRangeResult<TimeSeriesEntry> TimeSeriesRangeResult(BlittableJsonReaderObject json);

        // Typed time series are generic in the user's own values class. Every member of that type is ignored, so the entries are
        // created as the type the caller asks for and filled as their base type, and PostDeserialization sets the values from them.

        [BlittableJsonDeserializer]
        private static partial void Fill(BlittableJsonReaderObject json, TimeSeriesEntry entry);

        [BlittableJsonDeserializer]
        private static partial void Fill(BlittableJsonReaderObject json, TimeSeriesRangeAggregation aggregation);

        [BlittableJsonDeserializer]
        private static partial void Fill(BlittableJsonReaderObject json, TimeSeriesRangeResult result);

        internal static TEntry ReadTimeSeriesEntry<TEntry>(BlittableJsonReaderObject json) where TEntry : ITimeSeriesQueryStreamEntry
        {
            // The callers cannot require new(), and the parameterless constructor of TimeSeriesRollupEntry<TValues> is internal.
            TEntry entry = (TEntry)Activator.CreateInstance(typeof(TEntry), nonPublic: true);
            switch (entry)
            {
                case TimeSeriesEntry timeSeriesEntry:
                    Fill(json, timeSeriesEntry);
                    break;
                case TimeSeriesRangeAggregation aggregation:
                    Fill(json, aggregation);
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
            Fill(json, result);
            result.Entries = JsonDeserializationBase.ToArray(json, nameof(TimeSeriesRangeResult<TEntry>.Entries), ReadTimeSeriesEntry<TEntry>);
            ((IPostJsonDeserialization)result).PostDeserialization();
            return result;
        }

        [BlittableJsonDeserializer]
        internal static partial GetRevisionsCountOperation.DocumentRevisionsCount DocumentRevisionsCount(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial DatabaseSettings DatabaseSettings(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial SchemaValidationConfiguration SchemaValidationConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PutTrafficWatchConfigurationOperation.Parameters GetTrafficWatchConfigurationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        internal static partial ConfigurePostgreSqlOperationResult ConfigurePostgreSqlOperationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PeriodicBackupConfiguration PeriodicBackupConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ElasticSearchEtlConfiguration ElasticSearchEtlConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial OlapEtlConfiguration OlapEtlConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial QueueEtlConfiguration QueueEtlConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial RavenEtlConfiguration RavenEtlConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial SqlEtlConfiguration SqlEtlConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial SnowflakeEtlConfiguration SnowflakeEtlConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial EmbeddingsGenerationConfiguration EmbeddingsGenerationConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial GenAiConfiguration AiGenConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ElasticSearchConnectionString ElasticSearchConnectionString(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial SqlConnectionString SqlConnectionString(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RavenConnectionString RavenConnectionString(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial QueueConnectionString QueueConnectionString(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OlapConnectionString OlapConnectionString(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial SnowflakeConnectionString SnowflakeConnectionString(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial AiConnectionString AiConnectionString(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OngoingTaskQueueSink GetOngoingTaskQueueSinkResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OngoingTaskCdcSink GetOngoingTaskCdcSinkResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial DeleteRevisionsOperation.Result DeleteRevisionsResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial EmbeddingsGeneration GetOngoingTaskEmbeddingsGenerationResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial GenAi GetOngoingTaskGenAiResult(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial AiAgentConfiguration AiAgentConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial GetAiAgentsResponse GetAiAgentsResponse(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial AiAgentConfigurationResult AiAgentConfigurationResult(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial AiUsage AiUsage(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial AiAgentActionRequest ActionRequest(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial AiAgentActionResponse ActionResponse(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial AiAgentArtificialActionResponse AiAgentArtificialAction(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial AiConversationCreationOptions ConversationCreationOptions(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial AiConversationMessagesResult AiConversationMessagesResult(BlittableJsonReaderObject json);
    }
}

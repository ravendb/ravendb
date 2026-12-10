using System;
using System.Collections.Concurrent;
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
    [GenerateJsonDeserializers]
    internal sealed partial class JsonDeserializationClient : JsonDeserializationBase
    {
        public static partial Func<BlittableJsonReaderObject, IsDatabaseLoadedCommand.CommandResult> IsDatabaseLoadedCommandResult { get; }

        public static partial Func<BlittableJsonReaderObject, GetConflictsResult.Conflict> DocumentConflict { get; }

        public static partial Func<BlittableJsonReaderObject, GetConflictsResult> GetConflictsResult { get; }

        public static partial Func<BlittableJsonReaderObject, GetDocumentsResult> GetDocumentsResult { get; }

        public static partial Func<BlittableJsonReaderObject, ConditionalGetResult> ConditionalGetResult { get; }

        public static partial Func<BlittableJsonReaderObject, PutResult> PutResult { get; }

        public static partial Func<BlittableJsonReaderObject, AttachmentDetails> AttachmentDetails { get; }
      
        public static partial Func<BlittableJsonReaderObject, RemoteAttachmentParameters> RemoteAttachmentParameters { get; }

        public static partial Func<BlittableJsonReaderObject, AttachmentName> AttachmentName { get; }

        public static partial Func<BlittableJsonReaderObject, QueryResult> QueryResult { get; }
        
        public static partial Func<BlittableJsonReaderObject, ChangesSupportedFeatures> ChangesSupportedFeatures { get; }

        public static partial Func<BlittableJsonReaderObject, Topology> Topology { get; }

        public static partial Func<BlittableJsonReaderObject, ClusterTopologyResponse> ClusterTopology { get; }

        public static partial Func<BlittableJsonReaderObject, NodeInfo> NodeInfo { get; }

        public static partial Func<BlittableJsonReaderObject, TcpConnectionHeaderMessage> TcpConnectionHeaderMessage { get; }

        public static partial Func<BlittableJsonReaderObject, TcpConnectionHeaderResponse> TcpConnectionHeaderResponse { get; }

        public static partial Func<BlittableJsonReaderObject, DatabasePutResult> DatabasePutResult { get; }

        public static partial Func<BlittableJsonReaderObject, ModifyDatabaseTopologyResult> ModifyDatabaseTopologyResult { get; }

        public static partial Func<BlittableJsonReaderObject, GetLogsConfigurationResult> GetLogsConfigurationResult { get; }

        public static partial Func<BlittableJsonReaderObject, ModifyOngoingTaskResult> ModifyOngoingTaskResult { get; }

        public static partial Func<BlittableJsonReaderObject, OngoingTaskSubscription> GetOngoingTaskSubscriptionResult { get; }

        public static partial Func<BlittableJsonReaderObject, OngoingTaskPullReplicationAsSink> OngoingTaskPullReplicationAsSinkResult { get; }

        public static partial Func<BlittableJsonReaderObject, OngoingTaskPullReplicationAsHub> OngoingTaskPullReplicationAsHubResult { get; }

        public static partial Func<BlittableJsonReaderObject, PullReplicationDefinitionAndCurrentConnections> PullReplicationDefinitionAndCurrentConnectionsResult { get; }

        public static partial Func<BlittableJsonReaderObject, OngoingTaskReplication> GetOngoingTaskReplicationResult { get; }

        public static partial Func<BlittableJsonReaderObject, OngoingTaskRavenEtl> GetOngoingTaskRavenEtlResult { get; }

        public static partial Func<BlittableJsonReaderObject, OngoingTaskOlapEtl> GetOngoingTaskOlapEtlResult { get; }
        
        public static partial Func<BlittableJsonReaderObject, OngoingTaskElasticSearchEtl> GetOngoingTaskElasticSearchEtlResult { get; }
        
        public static partial Func<BlittableJsonReaderObject, OngoingTaskQueueEtl> GetOngoingTaskQueueEtlResult { get; }
        
        public static partial Func<BlittableJsonReaderObject, OngoingTaskSnowflakeEtl> GetOngoingTaskSnowflakeEtlResult { get; }

        public static partial Func<BlittableJsonReaderObject, OngoingTaskBackup> GetOngoingTaskBackupResult { get; }

        public static partial Func<BlittableJsonReaderObject, OngoingTaskSqlEtl> GetOngoingTaskSqlEtlResult { get; }

        public static partial Func<BlittableJsonReaderObject, ModifySolverResult> ModifySolverResult { get; }

        public static partial Func<BlittableJsonReaderObject, ModifyOrchestratorTopologyResult> ModifyOrchestratorTopologyResult { get; }
        
        public static partial Func<BlittableJsonReaderObject, AddDatabaseShardResult> AddDatabaseShardResult { get; }

        public static partial Func<BlittableJsonReaderObject, DisableDatabaseToggleResult> DisableResourceToggleResult { get; }

        public static partial Func<BlittableJsonReaderObject, BlittableArrayResult> BlittableArrayResult { get; }

        public static partial Func<BlittableJsonReaderObject, BatchCommandResult> BatchCommandResult { get; }

        public static partial Func<BlittableJsonReaderObject, DatabaseStatistics> GetStatisticsResult { get; }

        public static partial Func<BlittableJsonReaderObject, EssentialDatabaseStatistics> GetEssentialDatabaseStatistics { get; }

        public static partial Func<BlittableJsonReaderObject, DetailedDatabaseStatistics> GetDetailedStatisticsResult { get; }

        public static partial Func<BlittableJsonReaderObject, TimeSeriesStatistics> GetTimeSeriesStatisticsResult { get; }

        public static partial Func<BlittableJsonReaderObject, OperationIdResult> OperationIdResult { get; }
        
        public static partial Func<BlittableJsonReaderObject, ReplayTxOperationResult> GetReplayTrxOperationResult { get; }

        public static partial Func<BlittableJsonReaderObject, HiLoResult> HiLoResult { get; }

        public static partial Func<BlittableJsonReaderObject, TcpConnectionInfo> TcpConnectionInfo { get; }

        public static partial Func<BlittableJsonReaderObject, SubscriptionConnectionServerMessage> SubscriptionNextObjectResult { get; }

        public static partial Func<BlittableJsonReaderObject, CreateSubscriptionResult> CreateSubscriptionResult { get; }

        public static partial Func<BlittableJsonReaderObject, UpdateSubscriptionResult> UpdateSubscriptionResult { get; }

        public static partial Func<BlittableJsonReaderObject, GetSubscriptionsResult> GetSubscriptionsResult { get; }

        public static partial Func<BlittableJsonReaderObject, TermsQueryResult> TermsQueryResult { get; }

        public static partial Func<BlittableJsonReaderObject, IndexingStatus> IndexingStatus { get; }

        public static partial Func<BlittableJsonReaderObject, GetIndexesResponse> GetIndexesResponse { get; }

        public static partial Func<BlittableJsonReaderObject, GetIndexNamesResponse> GetIndexNamesResponse { get; }

        public static partial Func<BlittableJsonReaderObject, GetIndexStatisticsResponse> GetIndexStatisticsResponse { get; }

        public static partial Func<BlittableJsonReaderObject, PutIndexesResponse> PutIndexesResponse { get; }

        public static partial Func<BlittableJsonReaderObject, IndexErrors> IndexErrors { get; }

        public static partial Func<BlittableJsonReaderObject, PatchResult> PatchResult { get; }
        
        public static partial Func<BlittableJsonReaderObject, JsonPatchResult> JsonPatchResult { get; }

        public static partial Func<BlittableJsonReaderObject, GetCertificatesResponse> GetCertificatesResponse { get; }
        
        public static partial Func<BlittableJsonReaderObject, GetCertificatesMetadataResponse> GetCertificatesMetadataResponse { get; }

        public static partial Func<BlittableJsonReaderObject, BuildNumber> BuildNumber { get; }

        public static partial Func<BlittableJsonReaderObject, SubscriptionState> SubscriptionState { get; }

        public static partial Func<BlittableJsonReaderObject, CountersDetail> CountersDetail { get; }

        public static partial Func<BlittableJsonReaderObject, TimeSeriesEntry> TimeSeriesValue { get; }

        public static partial Func<BlittableJsonReaderObject, TimeSeriesDetails> TimeSeriesDetails { get; }

        internal static partial Func<BlittableJsonReaderObject, GetMultipleTimeSeriesRangesCommand.Response> TimeSeriesRangesResponse { get; }

        internal static partial Func<BlittableJsonReaderObject, GetMultipleTimeSeriesRangesCommand.RequestBody> TimeSeriesRangesRequestBody { get; }

        internal static partial Func<BlittableJsonReaderObject, ExceptionDispatcher.ExceptionSchema> ExceptionSchema { get; }

        internal static partial Func<BlittableJsonReaderObject, DeleteDatabaseResult> DeleteDatabaseResult { get; }

        internal static partial Func<BlittableJsonReaderObject, ConfigureExpirationOperationResult> ConfigureExpirationOperationResult { get; }
     
        internal static partial Func<BlittableJsonReaderObject, ConfigureRemoteAttachmentsOperationResult> ConfigureRemoteAttachmentsOperationResult { get; }
        internal static partial Func<BlittableJsonReaderObject, RemoteAttachmentsConfiguration> RemoteAttachmentsConfiguration { get; }

        internal static partial Func<BlittableJsonReaderObject, ConfigureRevisionsBinCleanerOperationResult> ConfigureRevisionsBinCleanerOperationResult { get; }
        
        internal static partial Func<BlittableJsonReaderObject, ConfigureDataArchivalOperationResult> ConfigureDataArchivalOperationResult { get; }
        
        internal static partial Func<BlittableJsonReaderObject, ConfigureSchemaValidationOperationResult> ConfigureSchemaValidationOperationResult { get; }
        
        internal static partial Func<BlittableJsonReaderObject, StartValidateSchemaOperationResult> StartValidateSchemaOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, DocumentCompressionConfigurationResult> DocumentCompressionConfigurationOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, ConfigureRevisionsForConflictsResult> ConfigRevisionsOnConflictOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, ConfigureRefreshOperationResult> ConfigureRefreshOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, UpdatePeriodicBackupOperationResult> ConfigurePeriodicBackupOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, StartBackupOperationResult> BackupDatabaseNowResult { get; }

        internal static partial Func<BlittableJsonReaderObject, GetPeriodicBackupStatusOperationResult> GetPeriodicBackupStatusOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, GetShardedPeriodicBackupStatusOperationResult> GetShardedPeriodicBackupStatusOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, PeriodicBackupStatus> PeriodicBackupStatus { get; }

        internal static partial Func<BlittableJsonReaderObject, ConfigureRevisionsOperationResult> ConfigureRevisionsOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, ConfigureTimeSeriesOperationResult> ConfigureTimeSeriesOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, ExternalReplication> ExternalReplication { get; }

        internal static partial Func<BlittableJsonReaderObject, PullReplicationAsSink> PullReplicationAsSink { get; }

        internal static partial Func<BlittableJsonReaderObject, ReplicationHubAccess> ReplicationHubAccess { get; }
        
        internal static partial Func<BlittableJsonReaderObject, PullReplicationDefinition> PullReplicationDefinition { get; }
        
        internal static partial Func<BlittableJsonReaderObject, AddEtlOperationResult> AddEtlOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, AddEmbeddingsGenerationOperationResult> AddEmbeddingsGenerationOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, AddGenAiOperationResult> AddGenAiOperationResult { get; }
        
        internal static partial Func<BlittableJsonReaderObject, AddQueueSinkOperationResult> AddQueueSinkOperationResult { get; }
        
        internal static partial Func<BlittableJsonReaderObject, ReplicationHubAccessResult> ReplicationHubAccessResult { get; }

        internal static partial Func<BlittableJsonReaderObject, UpdateEtlOperationResult> UpdateEtlOperationResult { get; }
        
        internal static partial Func<BlittableJsonReaderObject, UpdateQueueSinkOperationResult> UpdateQueueSinkOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, AddCdcSinkOperationResult> AddCdcSinkOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, TestCdcSinkMappingResult> TestCdcSinkMappingResult { get; }

        internal static partial Func<BlittableJsonReaderObject, TestCdcSinkMappingRequest> TestCdcSinkMappingRequest { get; }

        internal static partial Func<BlittableJsonReaderObject, CdcTestRequest> CdcTestRequest { get; }

        internal static partial Func<BlittableJsonReaderObject, CdcTestResult> CdcTestResult { get; }

        internal static partial Func<BlittableJsonReaderObject, CdcSinkSourceSchema> CdcSinkSourceSchema { get; }

        internal static partial Func<BlittableJsonReaderObject, CdcSinkSchemaRequest> CdcSinkSchemaRequest { get; }

        internal static partial Func<BlittableJsonReaderObject, UpdateCdcSinkOperationResult> UpdateCdcSinkOperationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, CdcSinkProcessState> CdcSinkProcessState { get; }

        internal static partial Func<BlittableJsonReaderObject, EtlProcessState> EtlProcessState { get; }
        
        internal static partial Func<BlittableJsonReaderObject, QueueSinkProcessState> QueueSinkProcessState { get; }

        internal static partial Func<BlittableJsonReaderObject, PutConnectionStringResult> PutConnectionStringResult { get; }

        internal static partial Func<BlittableJsonReaderObject, RemoveConnectionStringResult> RemoveConnectionStringResult { get; }

        internal static partial Func<BlittableJsonReaderObject, GetConnectionStringsResult> GetConnectionStringsResult { get; }

        internal static partial Func<BlittableJsonReaderObject, SmugglerResult> SmugglerResult { get; }

        internal static partial Func<BlittableJsonReaderObject, ClientConfiguration> ClientConfiguration { get; }

        internal static partial Func<BlittableJsonReaderObject, StudioConfiguration> StudioConfiguration { get; }

        internal static partial Func<BlittableJsonReaderObject, ServerWideStudioConfiguration> ServerWideStudioConfiguration { get; }

        internal static partial Func<BlittableJsonReaderObject, PutServerWideBackupConfigurationResponse> PutServerWideBackupConfigurationResponse { get; }
        
        internal static partial Func<BlittableJsonReaderObject, ServerWideExternalReplicationResponse> PutServerWideConfigurationResponse { get; }

        internal static partial Func<BlittableJsonReaderObject, PutServerWideConnectionStringResult> PutServerWideConnectionStringResult { get; }

        internal static partial Func<BlittableJsonReaderObject, RemoveServerWideConnectionStringResult> RemoveServerWideConnectionStringResult { get; }

        internal static partial Func<BlittableJsonReaderObject, GetServerWideBackupConfigurationsResponse> GetServerWideBackupConfigurationsResponse { get; }
        
        internal static partial Func<BlittableJsonReaderObject, GetServerWideExternalReplicationsResponse> GetServerWideExternalReplicationsResponse { get; }

        internal static partial Func<BlittableJsonReaderObject, GetClientConfigurationOperation.Result> ClientConfigurationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, ConflictSolver> ConflictSolverConfiguration { get; }
        
        internal static partial Func<BlittableJsonReaderObject, S3Settings> S3Settings { get; }

        internal static partial Func<BlittableJsonReaderObject, GlacierSettings> GlacierSettings { get; }

        internal static partial Func<BlittableJsonReaderObject, AzureSettings> AzureSettings { get; }

        internal static partial Func<BlittableJsonReaderObject, GoogleCloudSettings> GoogleCloudSettings { get; }

        internal static partial Func<BlittableJsonReaderObject, FtpSettings> FtpSettings { get; }

        internal static partial Func<BlittableJsonReaderObject, ClaimDomainResult> ClaimDomainResult { get; }

        internal static partial Func<BlittableJsonReaderObject, ForceRenewResult> ForceRenewResult { get; }

        internal static partial Func<BlittableJsonReaderObject, CounterBatch> CounterBatch { get; }

        internal static partial Func<BlittableJsonReaderObject, IndexDefinition> IndexDefinition { get; }

        internal static partial Func<BlittableJsonReaderObject, TimeSeriesIndexDefinition> TimeSeriesIndexDefinition { get; }

        internal static partial Func<BlittableJsonReaderObject, TimeSeriesRangeResult<TimeSeriesEntry>> TimeSeriesRangeResultOfEntry { get; }

        internal static readonly ConcurrentDictionary<Type, Func<BlittableJsonReaderObject, TimeSeriesRangeResult>> CacheForTimeSeriesRangeResult =
            new ConcurrentDictionary<Type, Func<BlittableJsonReaderObject, TimeSeriesRangeResult>>();

        internal static partial Func<BlittableJsonReaderObject, GetRevisionsCountOperation.DocumentRevisionsCount> DocumentRevisionsCount { get; }

        internal static partial Func<BlittableJsonReaderObject, DatabaseSettings> DatabaseSettings { get; }

        internal static partial Func<BlittableJsonReaderObject, SchemaValidationConfiguration> SchemaValidationConfiguration { get; }

        public static partial Func<BlittableJsonReaderObject, PutTrafficWatchConfigurationOperation.Parameters> GetTrafficWatchConfigurationResult { get; }

        internal static partial Func<BlittableJsonReaderObject, ConfigurePostgreSqlOperationResult> ConfigurePostgreSqlOperationResult { get; }

        public static partial Func<BlittableJsonReaderObject, PeriodicBackupConfiguration> PeriodicBackupConfiguration { get; }

        public static partial Func<BlittableJsonReaderObject, ElasticSearchEtlConfiguration> ElasticSearchEtlConfiguration { get; }
        
        public static partial Func<BlittableJsonReaderObject, OlapEtlConfiguration> OlapEtlConfiguration { get; }
        
        public static partial Func<BlittableJsonReaderObject, QueueEtlConfiguration> QueueEtlConfiguration { get; }
        
        public static partial Func<BlittableJsonReaderObject, RavenEtlConfiguration> RavenEtlConfiguration { get; }
        
        public static partial Func<BlittableJsonReaderObject, SqlEtlConfiguration> SqlEtlConfiguration { get; }
        
        public static partial Func<BlittableJsonReaderObject, SnowflakeEtlConfiguration> SnowflakeEtlConfiguration { get; }
        
        public static partial Func<BlittableJsonReaderObject, EmbeddingsGenerationConfiguration> EmbeddingsGenerationConfiguration { get; }
        
        public static partial Func<BlittableJsonReaderObject, GenAiConfiguration> AiGenConfiguration { get; }

        public static partial Func<BlittableJsonReaderObject, ElasticSearchConnectionString> ElasticSearchConnectionString { get; }

        public static partial Func<BlittableJsonReaderObject, SqlConnectionString> SqlConnectionString { get; }

        public static partial Func<BlittableJsonReaderObject, RavenConnectionString> RavenConnectionString { get; }

        public static partial Func<BlittableJsonReaderObject, QueueConnectionString> QueueConnectionString { get; }

        public static partial Func<BlittableJsonReaderObject, OlapConnectionString> OlapConnectionString { get; }
        
        public static partial Func<BlittableJsonReaderObject, SnowflakeConnectionString> SnowflakeConnectionString { get; }
        
        public static partial Func<BlittableJsonReaderObject, AiConnectionString> AiConnectionString { get; }

        public static partial Func<BlittableJsonReaderObject, OngoingTaskQueueSink> GetOngoingTaskQueueSinkResult { get; }

        public static partial Func<BlittableJsonReaderObject, OngoingTaskCdcSink> GetOngoingTaskCdcSinkResult { get; }

        public static partial Func<BlittableJsonReaderObject, DeleteRevisionsOperation.Result> DeleteRevisionsResult { get; }

        public static partial Func<BlittableJsonReaderObject, EmbeddingsGeneration> GetOngoingTaskEmbeddingsGenerationResult { get; }

        public static partial Func<BlittableJsonReaderObject, GenAi> GetOngoingTaskGenAiResult { get; }
        public static partial Func<BlittableJsonReaderObject, AiAgentConfiguration> AiAgentConfiguration { get; }

        public static partial Func<BlittableJsonReaderObject, GetAiAgentsResponse> GetAiAgentsResponse { get; }
        
        public static partial Func<BlittableJsonReaderObject, AiAgentConfigurationResult> AiAgentConfigurationResult { get; }
        
        public static partial Func<BlittableJsonReaderObject, AiUsage> AiUsage { get; }

        public static partial Func<BlittableJsonReaderObject, AiAgentActionRequest> ActionRequest { get; }

        public static partial Func<BlittableJsonReaderObject, AiAgentActionResponse> ActionResponse { get; }
        
        public static partial Func<BlittableJsonReaderObject, AiAgentArtificialActionResponse> AiAgentArtificialAction { get; }

        public static partial Func<BlittableJsonReaderObject, AiConversationCreationOptions> ConversationCreationOptions { get; }

        public static partial Func<BlittableJsonReaderObject, AiConversationMessagesResult> AiConversationMessagesResult { get; }
    }
}

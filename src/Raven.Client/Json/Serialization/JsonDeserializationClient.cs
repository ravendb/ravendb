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
    internal sealed class JsonDeserializationClient : JsonDeserializationBase
    {
        public static Func<BlittableJsonReaderObject, IsDatabaseLoadedCommand.CommandResult> IsDatabaseLoadedCommandResult => Deserializer<IsDatabaseLoadedCommand.CommandResult>.Instance;

        public static Func<BlittableJsonReaderObject, GetConflictsResult.Conflict> DocumentConflict => Deserializer<GetConflictsResult.Conflict>.Instance;

        public static Func<BlittableJsonReaderObject, GetConflictsResult> GetConflictsResult => Deserializer<GetConflictsResult>.Instance;

        public static Func<BlittableJsonReaderObject, GetDocumentsResult> GetDocumentsResult => Deserializer<GetDocumentsResult>.Instance;

        public static Func<BlittableJsonReaderObject, ConditionalGetResult> ConditionalGetResult => Deserializer<ConditionalGetResult>.Instance;

        public static Func<BlittableJsonReaderObject, PutResult> PutResult => Deserializer<PutResult>.Instance;

        public static Func<BlittableJsonReaderObject, AttachmentDetails> AttachmentDetails => Deserializer<AttachmentDetails>.Instance;
      
        public static Func<BlittableJsonReaderObject, RemoteAttachmentParameters> RemoteAttachmentParameters => Deserializer<RemoteAttachmentParameters>.Instance;

        public static Func<BlittableJsonReaderObject, AttachmentName> AttachmentName => Deserializer<AttachmentName>.Instance;

        public static Func<BlittableJsonReaderObject, QueryResult> QueryResult => Deserializer<QueryResult>.Instance;
        
        public static Func<BlittableJsonReaderObject, ChangesSupportedFeatures> ChangesSupportedFeatures => Deserializer<ChangesSupportedFeatures>.Instance;

        public static Func<BlittableJsonReaderObject, Topology> Topology => Deserializer<Topology>.Instance;

        public static Func<BlittableJsonReaderObject, ClusterTopologyResponse> ClusterTopology => Deserializer<ClusterTopologyResponse>.Instance;

        public static Func<BlittableJsonReaderObject, NodeInfo> NodeInfo => Deserializer<NodeInfo>.Instance;

        public static Func<BlittableJsonReaderObject, TcpConnectionHeaderMessage> TcpConnectionHeaderMessage => Deserializer<TcpConnectionHeaderMessage>.Instance;

        public static Func<BlittableJsonReaderObject, TcpConnectionHeaderResponse> TcpConnectionHeaderResponse => Deserializer<TcpConnectionHeaderResponse>.Instance;

        public static Func<BlittableJsonReaderObject, DatabasePutResult> DatabasePutResult => Deserializer<DatabasePutResult>.Instance;

        public static Func<BlittableJsonReaderObject, ModifyDatabaseTopologyResult> ModifyDatabaseTopologyResult => Deserializer<ModifyDatabaseTopologyResult>.Instance;

        public static Func<BlittableJsonReaderObject, GetLogsConfigurationResult> GetLogsConfigurationResult => Deserializer<GetLogsConfigurationResult>.Instance;

        public static Func<BlittableJsonReaderObject, ModifyOngoingTaskResult> ModifyOngoingTaskResult => Deserializer<ModifyOngoingTaskResult>.Instance;

        public static Func<BlittableJsonReaderObject, OngoingTaskSubscription> GetOngoingTaskSubscriptionResult => Deserializer<OngoingTaskSubscription>.Instance;

        public static Func<BlittableJsonReaderObject, OngoingTaskPullReplicationAsSink> OngoingTaskPullReplicationAsSinkResult => Deserializer<OngoingTaskPullReplicationAsSink>.Instance;

        public static Func<BlittableJsonReaderObject, OngoingTaskPullReplicationAsHub> OngoingTaskPullReplicationAsHubResult => Deserializer<OngoingTaskPullReplicationAsHub>.Instance;

        public static Func<BlittableJsonReaderObject, PullReplicationDefinitionAndCurrentConnections> PullReplicationDefinitionAndCurrentConnectionsResult => Deserializer<PullReplicationDefinitionAndCurrentConnections>.Instance;

        public static Func<BlittableJsonReaderObject, OngoingTaskReplication> GetOngoingTaskReplicationResult => Deserializer<OngoingTaskReplication>.Instance;

        public static Func<BlittableJsonReaderObject, OngoingTaskRavenEtl> GetOngoingTaskRavenEtlResult => Deserializer<OngoingTaskRavenEtl>.Instance;

        public static Func<BlittableJsonReaderObject, OngoingTaskOlapEtl> GetOngoingTaskOlapEtlResult => Deserializer<OngoingTaskOlapEtl>.Instance;
        
        public static Func<BlittableJsonReaderObject, OngoingTaskElasticSearchEtl> GetOngoingTaskElasticSearchEtlResult => Deserializer<OngoingTaskElasticSearchEtl>.Instance;
        
        public static Func<BlittableJsonReaderObject, OngoingTaskQueueEtl> GetOngoingTaskQueueEtlResult => Deserializer<OngoingTaskQueueEtl>.Instance;
        
        public static Func<BlittableJsonReaderObject, OngoingTaskSnowflakeEtl> GetOngoingTaskSnowflakeEtlResult => Deserializer<OngoingTaskSnowflakeEtl>.Instance;

        public static Func<BlittableJsonReaderObject, OngoingTaskBackup> GetOngoingTaskBackupResult => Deserializer<OngoingTaskBackup>.Instance;

        public static Func<BlittableJsonReaderObject, OngoingTaskSqlEtl> GetOngoingTaskSqlEtlResult => Deserializer<OngoingTaskSqlEtl>.Instance;

        public static Func<BlittableJsonReaderObject, ModifySolverResult> ModifySolverResult => Deserializer<ModifySolverResult>.Instance;

        public static Func<BlittableJsonReaderObject, ModifyOrchestratorTopologyResult> ModifyOrchestratorTopologyResult => Deserializer<ModifyOrchestratorTopologyResult>.Instance;
        
        public static Func<BlittableJsonReaderObject, AddDatabaseShardResult> AddDatabaseShardResult => Deserializer<AddDatabaseShardResult>.Instance;

        public static Func<BlittableJsonReaderObject, DisableDatabaseToggleResult> DisableResourceToggleResult => Deserializer<DisableDatabaseToggleResult>.Instance;

        public static Func<BlittableJsonReaderObject, BlittableArrayResult> BlittableArrayResult => Deserializer<BlittableArrayResult>.Instance;

        public static Func<BlittableJsonReaderObject, BatchCommandResult> BatchCommandResult => Deserializer<BatchCommandResult>.Instance;

        public static Func<BlittableJsonReaderObject, DatabaseStatistics> GetStatisticsResult => Deserializer<DatabaseStatistics>.Instance;

        public static Func<BlittableJsonReaderObject, EssentialDatabaseStatistics> GetEssentialDatabaseStatistics => Deserializer<EssentialDatabaseStatistics>.Instance;

        public static Func<BlittableJsonReaderObject, DetailedDatabaseStatistics> GetDetailedStatisticsResult => Deserializer<DetailedDatabaseStatistics>.Instance;

        public static Func<BlittableJsonReaderObject, TimeSeriesStatistics> GetTimeSeriesStatisticsResult => Deserializer<TimeSeriesStatistics>.Instance;

        public static Func<BlittableJsonReaderObject, OperationIdResult> OperationIdResult => Deserializer<OperationIdResult>.Instance;
        
        public static Func<BlittableJsonReaderObject, ReplayTxOperationResult> GetReplayTrxOperationResult => Deserializer<ReplayTxOperationResult>.Instance;

        public static Func<BlittableJsonReaderObject, HiLoResult> HiLoResult => Deserializer<HiLoResult>.Instance;

        public static Func<BlittableJsonReaderObject, TcpConnectionInfo> TcpConnectionInfo => Deserializer<TcpConnectionInfo>.Instance;

        public static Func<BlittableJsonReaderObject, SubscriptionConnectionServerMessage> SubscriptionNextObjectResult => Deserializer<SubscriptionConnectionServerMessage>.Instance;

        public static Func<BlittableJsonReaderObject, CreateSubscriptionResult> CreateSubscriptionResult => Deserializer<CreateSubscriptionResult>.Instance;

        public static Func<BlittableJsonReaderObject, UpdateSubscriptionResult> UpdateSubscriptionResult => Deserializer<UpdateSubscriptionResult>.Instance;

        public static Func<BlittableJsonReaderObject, GetSubscriptionsResult> GetSubscriptionsResult => Deserializer<GetSubscriptionsResult>.Instance;

        public static Func<BlittableJsonReaderObject, TermsQueryResult> TermsQueryResult => Deserializer<TermsQueryResult>.Instance;

        public static Func<BlittableJsonReaderObject, IndexingStatus> IndexingStatus => Deserializer<IndexingStatus>.Instance;

        public static Func<BlittableJsonReaderObject, GetIndexesResponse> GetIndexesResponse => Deserializer<GetIndexesResponse>.Instance;

        public static Func<BlittableJsonReaderObject, GetIndexNamesResponse> GetIndexNamesResponse => Deserializer<GetIndexNamesResponse>.Instance;

        public static Func<BlittableJsonReaderObject, GetIndexStatisticsResponse> GetIndexStatisticsResponse => Deserializer<GetIndexStatisticsResponse>.Instance;

        public static Func<BlittableJsonReaderObject, PutIndexesResponse> PutIndexesResponse => Deserializer<PutIndexesResponse>.Instance;

        public static Func<BlittableJsonReaderObject, IndexErrors> IndexErrors => Deserializer<IndexErrors>.Instance;

        public static Func<BlittableJsonReaderObject, PatchResult> PatchResult => Deserializer<PatchResult>.Instance;
        
        public static Func<BlittableJsonReaderObject, JsonPatchResult> JsonPatchResult => Deserializer<JsonPatchResult>.Instance;

        public static Func<BlittableJsonReaderObject, GetCertificatesResponse> GetCertificatesResponse => Deserializer<GetCertificatesResponse>.Instance;
        
        public static Func<BlittableJsonReaderObject, GetCertificatesMetadataResponse> GetCertificatesMetadataResponse => Deserializer<GetCertificatesMetadataResponse>.Instance;

        public static Func<BlittableJsonReaderObject, BuildNumber> BuildNumber => Deserializer<BuildNumber>.Instance;

        public static Func<BlittableJsonReaderObject, SubscriptionState> SubscriptionState => Deserializer<SubscriptionState>.Instance;

        public static Func<BlittableJsonReaderObject, CountersDetail> CountersDetail => Deserializer<CountersDetail>.Instance;

        public static Func<BlittableJsonReaderObject, TimeSeriesEntry> TimeSeriesValue => Deserializer<TimeSeriesEntry>.Instance;

        public static Func<BlittableJsonReaderObject, TimeSeriesDetails> TimeSeriesDetails => Deserializer<TimeSeriesDetails>.Instance;

        internal static Func<BlittableJsonReaderObject, GetMultipleTimeSeriesRangesCommand.Response> TimeSeriesRangesResponse => Deserializer<GetMultipleTimeSeriesRangesCommand.Response>.Instance;

        internal static Func<BlittableJsonReaderObject, GetMultipleTimeSeriesRangesCommand.RequestBody> TimeSeriesRangesRequestBody => Deserializer<GetMultipleTimeSeriesRangesCommand.RequestBody>.Instance;

        internal static Func<BlittableJsonReaderObject, ExceptionDispatcher.ExceptionSchema> ExceptionSchema => Deserializer<ExceptionDispatcher.ExceptionSchema>.Instance;

        internal static Func<BlittableJsonReaderObject, DeleteDatabaseResult> DeleteDatabaseResult => Deserializer<DeleteDatabaseResult>.Instance;

        internal static Func<BlittableJsonReaderObject, ConfigureExpirationOperationResult> ConfigureExpirationOperationResult => Deserializer<ConfigureExpirationOperationResult>.Instance;
     
        internal static Func<BlittableJsonReaderObject, ConfigureRemoteAttachmentsOperationResult> ConfigureRemoteAttachmentsOperationResult => Deserializer<ConfigureRemoteAttachmentsOperationResult>.Instance;
        internal static Func<BlittableJsonReaderObject, RemoteAttachmentsConfiguration> RemoteAttachmentsConfiguration => Deserializer<RemoteAttachmentsConfiguration>.Instance;

        internal static Func<BlittableJsonReaderObject, ConfigureRevisionsBinCleanerOperationResult> ConfigureRevisionsBinCleanerOperationResult => Deserializer<ConfigureRevisionsBinCleanerOperationResult>.Instance;
        
        internal static Func<BlittableJsonReaderObject, ConfigureDataArchivalOperationResult> ConfigureDataArchivalOperationResult => Deserializer<ConfigureDataArchivalOperationResult>.Instance;
        
        internal static Func<BlittableJsonReaderObject, ConfigureSchemaValidationOperationResult> ConfigureSchemaValidationOperationResult => Deserializer<ConfigureSchemaValidationOperationResult>.Instance;
        
        internal static Func<BlittableJsonReaderObject, StartValidateSchemaOperationResult> StartValidateSchemaOperationResult => Deserializer<StartValidateSchemaOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, DocumentCompressionConfigurationResult> DocumentCompressionConfigurationOperationResult => Deserializer<DocumentCompressionConfigurationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, ConfigureRevisionsForConflictsResult> ConfigRevisionsOnConflictOperationResult => Deserializer<ConfigureRevisionsForConflictsResult>.Instance;

        internal static Func<BlittableJsonReaderObject, ConfigureRefreshOperationResult> ConfigureRefreshOperationResult => Deserializer<ConfigureRefreshOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, UpdatePeriodicBackupOperationResult> ConfigurePeriodicBackupOperationResult => Deserializer<UpdatePeriodicBackupOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, StartBackupOperationResult> BackupDatabaseNowResult => Deserializer<StartBackupOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, GetPeriodicBackupStatusOperationResult> GetPeriodicBackupStatusOperationResult => Deserializer<GetPeriodicBackupStatusOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, GetShardedPeriodicBackupStatusOperationResult> GetShardedPeriodicBackupStatusOperationResult => Deserializer<GetShardedPeriodicBackupStatusOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, PeriodicBackupStatus> PeriodicBackupStatus => Deserializer<PeriodicBackupStatus>.Instance;

        internal static Func<BlittableJsonReaderObject, ConfigureRevisionsOperationResult> ConfigureRevisionsOperationResult => Deserializer<ConfigureRevisionsOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, ConfigureTimeSeriesOperationResult> ConfigureTimeSeriesOperationResult => Deserializer<ConfigureTimeSeriesOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, ExternalReplication> ExternalReplication => Deserializer<ExternalReplication>.Instance;

        internal static Func<BlittableJsonReaderObject, PullReplicationAsSink> PullReplicationAsSink => Deserializer<PullReplicationAsSink>.Instance;

        internal static Func<BlittableJsonReaderObject, ReplicationHubAccess> ReplicationHubAccess => Deserializer<ReplicationHubAccess>.Instance;
        
        internal static Func<BlittableJsonReaderObject, PullReplicationDefinition> PullReplicationDefinition => Deserializer<PullReplicationDefinition>.Instance;
        
        internal static Func<BlittableJsonReaderObject, AddEtlOperationResult> AddEtlOperationResult => Deserializer<AddEtlOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, AddEmbeddingsGenerationOperationResult> AddEmbeddingsGenerationOperationResult => Deserializer<AddEmbeddingsGenerationOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, AddGenAiOperationResult> AddGenAiOperationResult => Deserializer<AddGenAiOperationResult>.Instance;
        
        internal static Func<BlittableJsonReaderObject, AddQueueSinkOperationResult> AddQueueSinkOperationResult => Deserializer<AddQueueSinkOperationResult>.Instance;
        
        internal static Func<BlittableJsonReaderObject, ReplicationHubAccessResult> ReplicationHubAccessResult => Deserializer<ReplicationHubAccessResult>.Instance;

        internal static Func<BlittableJsonReaderObject, UpdateEtlOperationResult> UpdateEtlOperationResult => Deserializer<UpdateEtlOperationResult>.Instance;
        
        internal static Func<BlittableJsonReaderObject, UpdateQueueSinkOperationResult> UpdateQueueSinkOperationResult => Deserializer<UpdateQueueSinkOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, AddCdcSinkOperationResult> AddCdcSinkOperationResult => Deserializer<AddCdcSinkOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, TestCdcSinkMappingResult> TestCdcSinkMappingResult => Deserializer<TestCdcSinkMappingResult>.Instance;

        internal static Func<BlittableJsonReaderObject, TestCdcSinkMappingRequest> TestCdcSinkMappingRequest => Deserializer<TestCdcSinkMappingRequest>.Instance;

        internal static Func<BlittableJsonReaderObject, CdcTestRequest> CdcTestRequest => Deserializer<CdcTestRequest>.Instance;

        internal static Func<BlittableJsonReaderObject, CdcTestResult> CdcTestResult => Deserializer<CdcTestResult>.Instance;

        internal static Func<BlittableJsonReaderObject, CdcSinkSourceSchema> CdcSinkSourceSchema => Deserializer<CdcSinkSourceSchema>.Instance;

        internal static Func<BlittableJsonReaderObject, CdcSinkSchemaRequest> CdcSinkSchemaRequest => Deserializer<CdcSinkSchemaRequest>.Instance;

        internal static Func<BlittableJsonReaderObject, UpdateCdcSinkOperationResult> UpdateCdcSinkOperationResult => Deserializer<UpdateCdcSinkOperationResult>.Instance;

        internal static Func<BlittableJsonReaderObject, CdcSinkProcessState> CdcSinkProcessState => Deserializer<CdcSinkProcessState>.Instance;

        internal static Func<BlittableJsonReaderObject, EtlProcessState> EtlProcessState => Deserializer<EtlProcessState>.Instance;
        
        internal static Func<BlittableJsonReaderObject, QueueSinkProcessState> QueueSinkProcessState => Deserializer<QueueSinkProcessState>.Instance;

        internal static Func<BlittableJsonReaderObject, PutConnectionStringResult> PutConnectionStringResult => Deserializer<PutConnectionStringResult>.Instance;

        internal static Func<BlittableJsonReaderObject, RemoveConnectionStringResult> RemoveConnectionStringResult => Deserializer<RemoveConnectionStringResult>.Instance;

        internal static Func<BlittableJsonReaderObject, GetConnectionStringsResult> GetConnectionStringsResult => Deserializer<GetConnectionStringsResult>.Instance;

        internal static Func<BlittableJsonReaderObject, SmugglerResult> SmugglerResult => Deserializer<SmugglerResult>.Instance;

        internal static Func<BlittableJsonReaderObject, ClientConfiguration> ClientConfiguration => Deserializer<ClientConfiguration>.Instance;

        internal static Func<BlittableJsonReaderObject, StudioConfiguration> StudioConfiguration => Deserializer<StudioConfiguration>.Instance;

        internal static Func<BlittableJsonReaderObject, ServerWideStudioConfiguration> ServerWideStudioConfiguration => Deserializer<ServerWideStudioConfiguration>.Instance;

        internal static Func<BlittableJsonReaderObject, PutServerWideBackupConfigurationResponse> PutServerWideBackupConfigurationResponse => Deserializer<PutServerWideBackupConfigurationResponse>.Instance;
        
        internal static Func<BlittableJsonReaderObject, ServerWideExternalReplicationResponse> PutServerWideConfigurationResponse => Deserializer<ServerWideExternalReplicationResponse>.Instance;

        internal static Func<BlittableJsonReaderObject, PutServerWideConnectionStringResult> PutServerWideConnectionStringResult => Deserializer<PutServerWideConnectionStringResult>.Instance;

        internal static Func<BlittableJsonReaderObject, RemoveServerWideConnectionStringResult> RemoveServerWideConnectionStringResult => Deserializer<RemoveServerWideConnectionStringResult>.Instance;

        internal static Func<BlittableJsonReaderObject, GetServerWideBackupConfigurationsResponse> GetServerWideBackupConfigurationsResponse => Deserializer<GetServerWideBackupConfigurationsResponse>.Instance;
        
        internal static Func<BlittableJsonReaderObject, GetServerWideExternalReplicationsResponse> GetServerWideExternalReplicationsResponse => Deserializer<GetServerWideExternalReplicationsResponse>.Instance;

        internal static Func<BlittableJsonReaderObject, GetClientConfigurationOperation.Result> ClientConfigurationResult => Deserializer<GetClientConfigurationOperation.Result>.Instance;

        internal static Func<BlittableJsonReaderObject, ConflictSolver> ConflictSolverConfiguration => Deserializer<ConflictSolver>.Instance;
        
        internal static Func<BlittableJsonReaderObject, S3Settings> S3Settings => Deserializer<S3Settings>.Instance;

        internal static Func<BlittableJsonReaderObject, GlacierSettings> GlacierSettings => Deserializer<GlacierSettings>.Instance;

        internal static Func<BlittableJsonReaderObject, AzureSettings> AzureSettings => Deserializer<AzureSettings>.Instance;

        internal static Func<BlittableJsonReaderObject, GoogleCloudSettings> GoogleCloudSettings => Deserializer<GoogleCloudSettings>.Instance;

        internal static Func<BlittableJsonReaderObject, FtpSettings> FtpSettings => Deserializer<FtpSettings>.Instance;

        internal static Func<BlittableJsonReaderObject, ClaimDomainResult> ClaimDomainResult => Deserializer<ClaimDomainResult>.Instance;

        internal static Func<BlittableJsonReaderObject, ForceRenewResult> ForceRenewResult => Deserializer<ForceRenewResult>.Instance;

        internal static Func<BlittableJsonReaderObject, CounterBatch> CounterBatch => Deserializer<CounterBatch>.Instance;

        internal static Func<BlittableJsonReaderObject, IndexDefinition> IndexDefinition => Deserializer<IndexDefinition>.Instance;

        internal static Func<BlittableJsonReaderObject, TimeSeriesIndexDefinition> TimeSeriesIndexDefinition => Deserializer<TimeSeriesIndexDefinition>.Instance;

        internal static readonly ConcurrentDictionary<Type, Func<BlittableJsonReaderObject, TimeSeriesRangeResult>> CacheForTimeSeriesRangeResult =
            new ConcurrentDictionary<Type, Func<BlittableJsonReaderObject, TimeSeriesRangeResult>>();

        internal static Func<BlittableJsonReaderObject, GetRevisionsCountOperation.DocumentRevisionsCount> DocumentRevisionsCount => Deserializer<GetRevisionsCountOperation.DocumentRevisionsCount>.Instance;

        internal static Func<BlittableJsonReaderObject, DatabaseSettings> DatabaseSettings => Deserializer<DatabaseSettings>.Instance;

        internal static Func<BlittableJsonReaderObject, SchemaValidationConfiguration> SchemaValidationConfiguration => Deserializer<SchemaValidationConfiguration>.Instance;

        public static Func<BlittableJsonReaderObject, PutTrafficWatchConfigurationOperation.Parameters> GetTrafficWatchConfigurationResult => Deserializer<PutTrafficWatchConfigurationOperation.Parameters>.Instance;

        internal static Func<BlittableJsonReaderObject, ConfigurePostgreSqlOperationResult> ConfigurePostgreSqlOperationResult => Deserializer<ConfigurePostgreSqlOperationResult>.Instance;

        public static Func<BlittableJsonReaderObject, PeriodicBackupConfiguration> PeriodicBackupConfiguration => Deserializer<PeriodicBackupConfiguration>.Instance;

        public static Func<BlittableJsonReaderObject, ElasticSearchEtlConfiguration> ElasticSearchEtlConfiguration => Deserializer<ElasticSearchEtlConfiguration>.Instance;
        
        public static Func<BlittableJsonReaderObject, OlapEtlConfiguration> OlapEtlConfiguration => Deserializer<OlapEtlConfiguration>.Instance;
        
        public static Func<BlittableJsonReaderObject, QueueEtlConfiguration> QueueEtlConfiguration => Deserializer<QueueEtlConfiguration>.Instance;
        
        public static Func<BlittableJsonReaderObject, RavenEtlConfiguration> RavenEtlConfiguration => Deserializer<RavenEtlConfiguration>.Instance;
        
        public static Func<BlittableJsonReaderObject, SqlEtlConfiguration> SqlEtlConfiguration => Deserializer<SqlEtlConfiguration>.Instance;
        
        public static Func<BlittableJsonReaderObject, SnowflakeEtlConfiguration> SnowflakeEtlConfiguration => Deserializer<SnowflakeEtlConfiguration>.Instance;
        
        public static Func<BlittableJsonReaderObject, EmbeddingsGenerationConfiguration> EmbeddingsGenerationConfiguration => Deserializer<EmbeddingsGenerationConfiguration>.Instance;
        
        public static Func<BlittableJsonReaderObject, GenAiConfiguration> AiGenConfiguration => Deserializer<GenAiConfiguration>.Instance;

        public static Func<BlittableJsonReaderObject, ElasticSearchConnectionString> ElasticSearchConnectionString => Deserializer<ElasticSearchConnectionString>.Instance;

        public static Func<BlittableJsonReaderObject, SqlConnectionString> SqlConnectionString => Deserializer<SqlConnectionString>.Instance;

        public static Func<BlittableJsonReaderObject, RavenConnectionString> RavenConnectionString => Deserializer<RavenConnectionString>.Instance;

        public static Func<BlittableJsonReaderObject, QueueConnectionString> QueueConnectionString => Deserializer<QueueConnectionString>.Instance;

        public static Func<BlittableJsonReaderObject, OlapConnectionString> OlapConnectionString => Deserializer<OlapConnectionString>.Instance;
        
        public static Func<BlittableJsonReaderObject, SnowflakeConnectionString> SnowflakeConnectionString => Deserializer<SnowflakeConnectionString>.Instance;
        
        public static Func<BlittableJsonReaderObject, AiConnectionString> AiConnectionString => Deserializer<AiConnectionString>.Instance;

        public static Func<BlittableJsonReaderObject, OngoingTaskQueueSink> GetOngoingTaskQueueSinkResult => Deserializer<OngoingTaskQueueSink>.Instance;

        public static Func<BlittableJsonReaderObject, OngoingTaskCdcSink> GetOngoingTaskCdcSinkResult => Deserializer<OngoingTaskCdcSink>.Instance;

        public static Func<BlittableJsonReaderObject, DeleteRevisionsOperation.Result> DeleteRevisionsResult => Deserializer<DeleteRevisionsOperation.Result>.Instance;

        public static Func<BlittableJsonReaderObject, EmbeddingsGeneration> GetOngoingTaskEmbeddingsGenerationResult => Deserializer<EmbeddingsGeneration>.Instance;

        public static Func<BlittableJsonReaderObject, GenAi> GetOngoingTaskGenAiResult => Deserializer<GenAi>.Instance;
        public static Func<BlittableJsonReaderObject, AiAgentConfiguration> AiAgentConfiguration => Deserializer<AiAgentConfiguration>.Instance;

        public static Func<BlittableJsonReaderObject, GetAiAgentsResponse> GetAiAgentsResponse => Deserializer<GetAiAgentsResponse>.Instance;
        
        public static Func<BlittableJsonReaderObject, AiAgentConfigurationResult> AiAgentConfigurationResult => Deserializer<AiAgentConfigurationResult>.Instance;
        
        public static Func<BlittableJsonReaderObject, AiUsage> AiUsage => Deserializer<AiUsage>.Instance;

        public static Func<BlittableJsonReaderObject, AiAgentActionRequest> ActionRequest => Deserializer<AiAgentActionRequest>.Instance;

        public static Func<BlittableJsonReaderObject, AiAgentActionResponse> ActionResponse => Deserializer<AiAgentActionResponse>.Instance;
        
        public static Func<BlittableJsonReaderObject, AiAgentArtificialActionResponse> AiAgentArtificialAction => Deserializer<AiAgentArtificialActionResponse>.Instance;

        public static Func<BlittableJsonReaderObject, AiConversationCreationOptions> ConversationCreationOptions => Deserializer<AiConversationCreationOptions>.Instance;

        public static Func<BlittableJsonReaderObject, AiConversationMessagesResult> AiConversationMessagesResult => Deserializer<AiConversationMessagesResult>.Instance;

        private static class Deserializer<T>
        {
            public static readonly Func<BlittableJsonReaderObject, T> Instance = GenerateJsonDeserializationRoutine<T>();
        }
    }
}

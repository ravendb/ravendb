using System;
using System.Collections.Generic;
using Raven.Client.Documents.Attachments;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.DataArchival;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.Configuration;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.ETL.ElasticSearch;
using Raven.Client.Documents.Operations.ETL.OLAP;
using Raven.Client.Documents.Operations.ETL.Queue;
using Raven.Client.Documents.Operations.ETL.Snowflake;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Client.Documents.Operations.Expiration;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.QueueSink;
using Raven.Client.Documents.Operations.Refresh;
using Raven.Client.Documents.Operations.Replication;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Client.Documents.Operations.TimeSeries;
using Raven.Client.Documents.Queries.Sorting;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations.Configuration;
using Raven.Client.ServerWide.Operations.ConnectionStrings;
using Raven.Client.ServerWide.Operations.Integrations.PostgreSQL;
using Raven.Client.ServerWide.Operations.OngoingTasks;
using Raven.Client.ServerWide.Sharding;
using Raven.Server.Documents.Patch;
using Raven.Server.Documents.Replication;
using Raven.Server.Integrations.PostgreSQL.Commands;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Commands.Analyzers;
using Raven.Server.ServerWide.Commands.ConnectionStrings;
using Raven.Server.ServerWide.Commands.ETL;
using Raven.Server.ServerWide.Commands.Indexes;
using Raven.Server.ServerWide.Commands.Monitoring.Snmp;
using Raven.Server.ServerWide.Commands.PeriodicBackup;
using Raven.Server.ServerWide.Commands.CdcSink;
using Raven.Server.ServerWide.Commands.QueueSink;
using Raven.Server.ServerWide.Commands.Sharding;
using Raven.Server.ServerWide.Commands.Sorters;
using Raven.Server.ServerWide.Commands.Subscriptions;
using Sparrow.Json;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Server.ServerWide.Commands.AI;
using AddEmbeddingsGenerationCommand = Raven.Server.ServerWide.Commands.AI.AddEmbeddingsGenerationCommand;
using Raven.Client.Documents.Operations.SchemaValidation;

namespace Raven.Server.ServerWide
{
    internal sealed partial class JsonDeserializationCluster
    {
        [BlittableJsonDeserializer]
        public static partial DetailedReplicationHubAccess DetailedReplicationHubAccess(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial UpdateClusterIdentityCommand UpdateClusterIdentityCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial IncrementClusterIdentityCommand IncrementClusterIdentityCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial IncrementClusterIdentitiesBatchCommand IncrementClusterIdentitiesBatchCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial DeleteValueCommand DeleteValueCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial DeleteMultipleValuesCommand DeleteMultipleValuesCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial AddDatabaseCommand AddDatabaseCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial DatabaseRecord DatabaseRecord(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial DatabaseTopology DatabaseTopology(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ShardBucketRange ShardRangeAssignment(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RemoveNodeFromDatabaseCommand RemoveNodeFromDatabaseCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RemoveNodeFromClusterCommand RemoveNodeFromClusterCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ExpirationConfiguration ExpirationConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RevisionsBinConfiguration RevisionsBinConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RefreshConfiguration RefreshConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial DataArchivalConfiguration DataArchivalConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial StudioConfiguration StudioConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial RemoteAttachmentsConfiguration RemoteAttachmentsConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PeriodicBackupConfiguration PeriodicBackupConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ServerWideBackupConfiguration ServerWideBackupConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PrefixedShardingSetting PrefixedShardingSetting(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ServerWideExternalReplication ServerWideExternalReplication(BlittableJsonReaderObject json);

        public static readonly Func<BlittableJsonReaderObject, ServerWideConnectionString> ServerWideConnectionString = blittable => Client.ServerWide.Operations.ConnectionStrings.ServerWideConnectionString.FromBlittable(blittable);

        [BlittableJsonDeserializer]
        public static partial ExternalReplicationState ExternalReplicationState(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ShardedExternalReplicationState ShardedExternalReplicationState(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RestoreBackupConfiguration RestoreBackupConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RestoreFromS3Configuration RestoreS3BackupConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RestoreFromAzureConfiguration RestoreAzureBackupConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RestoreFromGoogleCloudConfiguration RestoreGoogleCloudBackupConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial TimeSeriesConfiguration TimeSeriesConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial TimeSeriesCollectionConfiguration TimeSeriesCollectionConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial TimeSeriesPolicy TimeSeriesPolicy(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RevisionsConfiguration RevisionsConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial DocumentsCompressionConfiguration DocumentsCompressionConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial SchemaValidationConfiguration SchemaValidationConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RevisionsCollectionConfiguration RevisionsCollectionConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PullReplicationAsSink PullReplicationAsSink(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ExternalReplication ExternalReplication(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ConflictSolver ConflictSolverConfig(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RavenEtlConfiguration RavenEtlConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial SqlEtlConfiguration SqlEtlConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OlapEtlConfiguration OlapEtlConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ElasticSearchEtlConfiguration ElasticSearchEtlConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial QueueEtlConfiguration QueueEtlConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial SnowflakeEtlConfiguration SnowflakeEtlConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial EmbeddingsGenerationConfiguration EmbeddingsGenerationConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial GenAiConfiguration GenAiConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial AiAgentConfiguration AiAgentConfiguration(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial AddOrUpdateCompareExchangeCommand.CompareExchangeResult CompareExchangeResult(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial AdminJsScript AdminJsScript(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RavenConnectionString RavenConnectionString(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial SqlConnectionString SqlConnectionString(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OlapConnectionString OlapConnectionString(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial ElasticSearchConnectionString ElasticSearchConnectionString(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial QueueConnectionString QueueConnectionString(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial SnowflakeConnectionString SnowflakeConnectionString(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial AiConnectionString AiConnectionString(BlittableJsonReaderObject json);
        
        [BlittableJsonDeserializer]
        public static partial QueueSinkConfiguration QueueSinkConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial CdcSinkConfiguration CdcSinkConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial ClientConfiguration ClientConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial InstallUpdatedServerCertificateCommand InstallUpdatedServerCertificateCommand(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial ConfirmReceiptServerCertificateCommand ConfirmReceiptServerCertificateCommand(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial RecheckStatusOfServerCertificateCommand RecheckStatusOfServerCertificateCommand(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial ConfirmServerCertificateReplacedCommand ConfirmServerCertificateReplacedCommand(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial RecheckStatusOfServerCertificateReplacementCommand RecheckStatusOfServerCertificateReplacementCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial IndexHistoryEntry IndexHistoryEntry(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial IndexDefinition IndexDefinition(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial AutoIndexDefinition AutoIndexDefinition(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial RollingIndex RollingIndexes(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial SorterDefinition SorterDefinition(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PostgreSqlConfiguration PostgreSqlConfiguration(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial ShardBucketMigration BucketMigration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial OrchestratorConfiguration OrchestratorConfiguration(BlittableJsonReaderObject json);
        [BlittableJsonDeserializer]
        public static partial ShardingConfiguration ShardingConfiguration(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        public static partial PublishedServerUrls PublishedServerUrls(BlittableJsonReaderObject json);

        public static readonly Dictionary<string, Func<BlittableJsonReaderObject, CommandBase>> Commands = new Dictionary<string, Func<BlittableJsonReaderObject, CommandBase>>
        {
            [nameof(UnregisterReplicationHubAccessCommand)] = UnregisterReplicationHubAccessCommand,
            [nameof(RegisterReplicationHubAccessCommand)] = RegisterReplicationHubAccessCommand,
            [nameof(BulkRegisterReplicationHubAccessCommand)] = BulkRegisterReplicationHubAccessCommand,
            [nameof(AddOrUpdateCompareExchangeBatchCommand)] = AddOrUpdateCompareExchangeBatchCommand,
            [nameof(CleanCompareExchangeTombstonesCommand)] = CleanCompareExchangeTombstonesCommand,
            [nameof(DeleteExpiredCompareExchangeCommand)] = DeleteExpiredCompareExchangeCommand,
            [nameof(PutSubscriptionBatchCommand)] = PutSubscriptionBatchCommand,
            [nameof(PutShardedSubscriptionBatchCommand)] = PutShardedSubscriptionBatchCommand,
            [nameof(CleanUpClusterStateCommand)] = CleanUpClusterStateCommand,
            [nameof(ClusterTransactionCommand)] = ClusterTransactionCommand,
            [nameof(InstallUpdatedServerCertificateCommand)] = InstallUpdatedServerCertificateCommand,
            [nameof(ConfirmReceiptServerCertificateCommand)] = ConfirmReceiptServerCertificateCommand,
            [nameof(RecheckStatusOfServerCertificateCommand)] = RecheckStatusOfServerCertificateCommand,
            [nameof(ConfirmServerCertificateReplacedCommand)] = ConfirmServerCertificateReplacedCommand,
            [nameof(RecheckStatusOfServerCertificateReplacementCommand)] = RecheckStatusOfServerCertificateReplacementCommand,
            [nameof(AddOrUpdateCompareExchangeCommand)] = AddOrUpdateCompareExchangeCommand,
            [nameof(RemoveCompareExchangeCommand)] = RemoveCompareExchangeCommand,
            [nameof(EditTimeSeriesConfigurationCommand)] = EditTimeSeriesConfigurationCommand,
            [nameof(EditRevisionsConfigurationCommand)] = EditRevisionsConfigurationCommand,
            [nameof(EditRevisionsForConflictsConfigurationCommand)] = EditRevisionsForConflictsConfigurationCommand,
            [nameof(EditDatabaseClientConfigurationCommand)] = EditDatabaseClientConfigurationCommand,
            [nameof(EditExpirationCommand)] = EditExpirationCommand,
            [nameof(EditDataArchivalCommand)] = EditDataArchivalCommand,
            [nameof(EditRemoteAttachmentsCommand)] = EditRemoteAttachmentsCommand,
            [nameof(EditDocumentsCompressionCommand)] = EditDocumentsCompressionCommand,
            [nameof(EditRefreshCommand)] = EditRefreshCommand,
            [nameof(CreateNewShardCommand)] = CreateNewShardCommand,
            [nameof(DeleteDatabaseCommand)] = DeleteDatabaseCommand,
            [nameof(IncrementClusterIdentityCommand)] = IncrementClusterIdentityCommand,
            [nameof(IncrementClusterIdentitiesBatchCommand)] = IncrementClusterIdentitiesBatchCommand,
            [nameof(UpdateClusterIdentityCommand)] = UpdateClusterIdentityCommand,
            [nameof(PutIndexCommand)] = PutIndexCommand,
            [nameof(PutIndexesCommand)] = PutIndexesCommand,
            [nameof(PutAutoIndexCommand)] = PutAutoIndexCommand,
            [nameof(PutRollingIndexCommand)] = PutRollingIndexCommand,
            [nameof(DeleteIndexCommand)] = DeleteIndexCommand,
            [nameof(SetIndexLockCommand)] = SetIndexLockCommand,
            [nameof(SetIndexPriorityCommand)] = SetIndexPriorityCommand,
            [nameof(SetIndexStateCommand)] = SetIndexStateCommand,
            [nameof(ModifyConflictSolverCommand)] = ModifyConflictSolverCommand,
            [nameof(UpdateTopologyCommand)] = UpdateTopologyCommand,
            [nameof(UpdateExternalReplicationCommand)] = UpdateExternalReplicationCommand,
            [nameof(UpdatePullReplicationAsSinkCommand)] = UpdatePullReplicationAsSinkCommand,
            [nameof(UpdatePullReplicationAsHubCommand)] = UpdatePullReplicationAsHubCommand,
            [nameof(PromoteDatabaseNodeCommand)] = PromoteDatabaseNodeCommand,
            [nameof(ToggleTaskStateCommand)] = ToggleTaskStateCommand,
            [nameof(AddDatabaseCommand)] = AddDatabaseCommand,
            [nameof(DeleteValueCommand)] = DeleteValueCommand,
            [nameof(DeleteMultipleValuesCommand)] = DeleteMultipleValuesCommand,
            [nameof(PutLicenseCommand)] = PutLicenseCommand,
            [nameof(UpdateLicenseLimitsCommand)] = UpdateLicenseLimitsCommand,
            [nameof(PutLicenseLimitsCommand)] = PutLicenseLimitsCommand,
            [nameof(PutServerWideBackupConfigurationCommand)] = PutServerWideBackupConfigurationCommand,
            [nameof(DeleteServerWideBackupConfigurationCommand)] = DeleteServerWideBackupConfigurationCommand,
            [nameof(DeleteCertificateFromClusterCommand)] = DeleteCertificateFromClusterCommand,
            [nameof(DeleteCertificateCollectionFromClusterCommand)] = DeleteCertificateCollectionFromClusterCommand,
            [nameof(PutCertificateCommand)] = PutCertificateCommand,
            [nameof(PutCertificateWithSamePinningHashCommand)] = PutCertificateWithSamePinningHashCommand,
            [nameof(PutClientConfigurationCommand)] = PutClientConfigurationCommand,
            [nameof(PutServerWideStudioConfigurationCommand)] = PutServerWideStudioConfigurationCommand,
            [nameof(RemoveNodeFromDatabaseCommand)] = RemoveNodeFromDatabaseCommand,
            [nameof(AcknowledgeSubscriptionBatchCommand)] = AcknowledgeSubscriptionBatchCommand,
            [nameof(RecordBatchSubscriptionDocumentsCommand)] = RecordBatchSubscriptionDocumentsCommand,
            [nameof(PutSubscriptionCommand)] = PutSubscriptionCommand,
            [nameof(PutShardedSubscriptionCommand)] = PutShardedSubscriptionCommand,
            [nameof(ToggleSubscriptionStateCommand)] = ToggleSubscriptionStateCommand,
            [nameof(DeleteSubscriptionCommand)] = DeleteSubscriptionCommand,
            [nameof(UpdatePeriodicBackupCommand)] = UpdatePeriodicBackupCommand,
            [nameof(UpdatePeriodicBackupStatusCommand)] = UpdatePeriodicBackupStatusCommand,
            [nameof(AddRavenEtlCommand)] = AddRavenEtlCommand,
            [nameof(AddSqlEtlCommand)] = AddSqlEtlCommand,
            [nameof(AddOlapEtlCommand)] = AddOlapEtlCommand,
            [nameof(AddElasticSearchEtlCommand)] = AddElasticSearchEtlCommand,
            [nameof(AddQueueEtlCommand)] = AddQueueEtlCommand,
            [nameof(AddQueueSinkCommand)] = AddQueueSinkCommand,
            [nameof(AddCdcSinkCommand)] = AddCdcSinkCommand,
            [nameof(AddSnowflakeEtlCommand)] = AddSnowflakeEtlCommand,
            [nameof(AddEmbeddingsGenerationCommand)] = AddEmbeddingsGenerationCommand,
            [nameof(AddGenAiCommand)] = AddGenAiCommand,
            [nameof(UpdateRavenEtlCommand)] = UpdateRavenEtlCommand,
            [nameof(UpdateSqlEtlCommand)] = UpdateSqlEtlCommand,
            [nameof(UpdateOlapEtlCommand)] = UpdateOlapEtlCommand,
            [nameof(UpdateElasticSearchEtlCommand)] = UpdateElasticSearchEtlCommand,
            [nameof(UpdateQueueEtlCommand)] = UpdateQueueEtlCommand,
            [nameof(UpdateSnowflakeEtlCommand)] = UpdateSnowflakeEtlCommand,
            [nameof(UpdateEmbeddingsGenerationCommand)] = UpdateEmbeddingsGenerationCommand,
            [nameof(UpdateGenAiCommand)] = UpdateGenAiCommand,
            [nameof(UpdateEtlProcessStateCommand)] = UpdateEtlProcessStateCommand,
            [nameof(UpdateExternalReplicationStateCommand)] = UpdateExternalReplicationStateCommand,
            [nameof(ShardedUpdateExternalReplicationStateCommand)] = ShardedUpdateExternalReplicationStateCommand,
            [nameof(DeleteOngoingTaskCommand)] = DeleteOngoingTaskCommand,
            [nameof(PutRavenConnectionStringCommand)] = PutRavenConnectionStringCommand,
            [nameof(PutSqlConnectionStringCommand)] = PutSqlConnectionStringCommand,
            [nameof(PutOlapConnectionStringCommand)] = PutOlapConnectionStringCommand,
            [nameof(PutElasticSearchConnectionStringCommand)] = PutElasticSearchConnectionStringCommand,
            [nameof(PutQueueConnectionStringCommand)] = PutQueueConnectionStringCommand,
            [nameof(PutSnowflakeConnectionStringCommand)] = PutSnowflakeConnectionStringCommand,
            [nameof(PutAiConnectionStringCommand)] = PutAiConnectionStringCommand,
            [nameof(RemoveRavenConnectionStringCommand)] = RemoveRavenConnectionStringCommand,
            [nameof(RemoveSqlConnectionStringCommand)] = RemoveSqlConnectionStringCommand,
            [nameof(RemoveOlapConnectionStringCommand)] = RemoveOlapConnectionStringCommand,
            [nameof(RemoveElasticSearchConnectionStringCommand)] = RemoveElasticSearchConnectionStringCommand,
            [nameof(RemoveQueueConnectionStringCommand)] = RemoveQueueConnectionStringCommand,
            [nameof(RemoveSnowflakeConnectionStringCommand)] = RemoveSnowflakeConnectionStringCommand,
            [nameof(RemoveAiConnectionStringCommand)] = RemoveAiConnectionStringCommand,
            [nameof(RemoveNodeFromClusterCommand)] = RemoveNodeFromClusterCommand,
            [nameof(UpdateSubscriptionClientConnectionTime)] = UpdateSubscriptionClientConnectionTime,
            [nameof(UpdateSnmpDatabasesMappingCommand)] = UpdateSnmpDatabasesMappingCommand,
            [nameof(UpdateSnmpDatabaseIndexesMappingCommand)] = UpdateSnmpDatabaseIndexesMappingCommand,
            [nameof(RemoveEtlProcessStateCommand)] = RemoveEtlProcessStateCommand,
            [nameof(PutSortersCommand)] = PutSortersCommand,
            [nameof(DeleteSorterCommand)] = DeleteSorterCommand,
            [nameof(PutAnalyzersCommand)] = PutAnalyzersCommand,
            [nameof(DeleteAnalyzerCommand)] = DeleteAnalyzerCommand,
            [nameof(UpdateUnusedDatabaseIdsCommand)] = UpdateUnusedDatabaseIdsCommand,
            [nameof(ToggleDatabasesStateCommand)] = ToggleDatabasesStateCommand,
            [nameof(PutServerWideExternalReplicationCommand)] = PutServerWideExternalReplicationCommand,
            [nameof(DeleteServerWideTaskCommand)] = DeleteServerWideTaskCommand,
            [nameof(ToggleServerWideTaskStateCommand)] = ToggleServerWideTaskStateCommand,
            [nameof(PutServerWideAnalyzerCommand)] = PutServerWideAnalyzerCommand,
            [nameof(DeleteServerWideAnalyzerCommand)] = DeleteServerWideAnalyzerCommand,
            [nameof(PutServerWideSorterCommand)] = PutServerWideSorterCommand,
            [nameof(DeleteServerWideSorterCommand)] = DeleteServerWideSorterCommand,
            [nameof(PutServerWideConnectionStringCommand)] = PutServerWideConnectionStringCommand,
            [nameof(RemoveServerWideConnectionStringCommand)] = RemoveServerWideConnectionStringCommand,
            [nameof(DelayBackupCommand)] = DelayBackupCommand,
            [nameof(EditLockModeCommand)] = EditLockModeCommand,
            [nameof(EditPostgreSqlConfigurationCommand)] = EditPostgreSqlConfigurationCommand,
            [nameof(PutDatabaseStudioConfigurationCommand)] = PutDatabaseStudioConfigurationCommand,
            [nameof(PutDatabaseSettingsCommand)] = PutDatabaseSettingsCommand,
            [nameof(PutDatabaseClientConfigurationCommand)] = PutDatabaseClientConfigurationCommand,
            [nameof(PutIndexHistoryCommand)] = PutIndexHistoryCommand,
            [nameof(DeleteIndexHistoryCommand)] = DeleteIndexHistoryCommand,
            [nameof(StartBucketMigrationCommand)] = StartBucketMigrationCommand,
            [nameof(SourceMigrationSendCompletedCommand)] = SourceMigrationSendCompletedCommand,
            [nameof(DestinationMigrationConfirmCommand)] = DestinationMigrationConfirmCommand,
            [nameof(SourceMigrationCleanupCommand)] = SourceMigrationCleanupCommand,
            [nameof(UpdateServerPublishedUrlsCommand)] = UpdateServerPublishedUrlsCommand,
            [nameof(UpdateQueueSinkCommand)] = UpdateQueueSinkCommand,
            [nameof(UpdateQueueSinkProcessStateCommand)] = UpdateQueueSinkProcessStateCommand,
            [nameof(RemoveQueueSinkProcessStateCommand)] = RemoveQueueSinkProcessStateCommand,
            [nameof(UpdateCdcSinkCommand)] = UpdateCdcSinkCommand,
            [nameof(UpdateCdcSinkProcessStateCommand)] = UpdateCdcSinkProcessStateCommand,
            [nameof(RemoveCdcSinkProcessStateCommand)] = RemoveCdcSinkProcessStateCommand,
            [nameof(UpdateResponsibleNodeForTasksCommand)] = UpdateResponsibleNodeForTasksCommand,
            [nameof(AddPrefixedShardingSettingCommand)] = AddPrefixedShardingSettingCommand,
            [nameof(DeletePrefixedShardingSettingCommand)] = DeletePrefixedShardingSettingCommand,
            [nameof(UpdatePrefixedShardingSettingCommand)] = UpdatePrefixedShardingSettingCommand,
            [nameof(RevisionsBinConfigurationCommand)] = RevisionsBinConfigurationCommand,
            [nameof(AddOrUpdateAiAgentCommand)] = AddOrUpdateAiAgentCommand,
            [nameof(DeleteAiAgentCommand)] = DeleteAiAgentCommand,
            [nameof(EditSchemaValidationConfigurationCommand)] = EditSchemaValidationConfigurationCommand,
            [nameof(UpdateSnmpDatabaseEtlsMappingCommand)] = UpdateSnmpDatabaseEtlsMappingCommand,
            [nameof(UpdateSnmpDatabaseAiTasksMappingCommand)] = UpdateSnmpDatabaseAiTasksMappingCommand,
            [nameof(ModifyDatabaseSupportedFeaturesCommand)] = ModifyDatabaseSupportedFeaturesCommand,
            [nameof(UpdateSnmpDatabaseCdcSinksMappingCommand)] = UpdateSnmpDatabaseCdcSinksMappingCommand,
        };

        [BlittableJsonDeserializer]
        private static partial UnregisterReplicationHubAccessCommand UnregisterReplicationHubAccessCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RegisterReplicationHubAccessCommand RegisterReplicationHubAccessCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial BulkRegisterReplicationHubAccessCommand BulkRegisterReplicationHubAccessCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddOrUpdateCompareExchangeBatchCommand AddOrUpdateCompareExchangeBatchCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial CleanCompareExchangeTombstonesCommand CleanCompareExchangeTombstonesCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteExpiredCompareExchangeCommand DeleteExpiredCompareExchangeCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutSubscriptionBatchCommand PutSubscriptionBatchCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutShardedSubscriptionBatchCommand PutShardedSubscriptionBatchCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial CleanUpClusterStateCommand CleanUpClusterStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial ClusterTransactionCommand ClusterTransactionCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddOrUpdateCompareExchangeCommand AddOrUpdateCompareExchangeCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveCompareExchangeCommand RemoveCompareExchangeCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditTimeSeriesConfigurationCommand EditTimeSeriesConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditRevisionsConfigurationCommand EditRevisionsConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditRevisionsForConflictsConfigurationCommand EditRevisionsForConflictsConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditDatabaseClientConfigurationCommand EditDatabaseClientConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditExpirationCommand EditExpirationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditDataArchivalCommand EditDataArchivalCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditRemoteAttachmentsCommand EditRemoteAttachmentsCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditDocumentsCompressionCommand EditDocumentsCompressionCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditRefreshCommand EditRefreshCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial CreateNewShardCommand CreateNewShardCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteDatabaseCommand DeleteDatabaseCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutIndexCommand PutIndexCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutIndexesCommand PutIndexesCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutAutoIndexCommand PutAutoIndexCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutRollingIndexCommand PutRollingIndexCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteIndexCommand DeleteIndexCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial SetIndexLockCommand SetIndexLockCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial SetIndexPriorityCommand SetIndexPriorityCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial SetIndexStateCommand SetIndexStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial ModifyConflictSolverCommand ModifyConflictSolverCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateTopologyCommand UpdateTopologyCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateExternalReplicationCommand UpdateExternalReplicationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdatePullReplicationAsSinkCommand UpdatePullReplicationAsSinkCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdatePullReplicationAsHubCommand UpdatePullReplicationAsHubCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PromoteDatabaseNodeCommand PromoteDatabaseNodeCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial ToggleTaskStateCommand ToggleTaskStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutLicenseCommand PutLicenseCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateLicenseLimitsCommand UpdateLicenseLimitsCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutLicenseLimitsCommand PutLicenseLimitsCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutServerWideBackupConfigurationCommand PutServerWideBackupConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteServerWideBackupConfigurationCommand DeleteServerWideBackupConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteCertificateFromClusterCommand DeleteCertificateFromClusterCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteCertificateCollectionFromClusterCommand DeleteCertificateCollectionFromClusterCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutCertificateCommand PutCertificateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutCertificateWithSamePinningHashCommand PutCertificateWithSamePinningHashCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutClientConfigurationCommand PutClientConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutServerWideStudioConfigurationCommand PutServerWideStudioConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AcknowledgeSubscriptionBatchCommand AcknowledgeSubscriptionBatchCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RecordBatchSubscriptionDocumentsCommand RecordBatchSubscriptionDocumentsCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutSubscriptionCommand PutSubscriptionCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutShardedSubscriptionCommand PutShardedSubscriptionCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial ToggleSubscriptionStateCommand ToggleSubscriptionStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteSubscriptionCommand DeleteSubscriptionCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdatePeriodicBackupCommand UpdatePeriodicBackupCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdatePeriodicBackupStatusCommand UpdatePeriodicBackupStatusCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddRavenEtlCommand AddRavenEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddSqlEtlCommand AddSqlEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddOlapEtlCommand AddOlapEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddElasticSearchEtlCommand AddElasticSearchEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddQueueEtlCommand AddQueueEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddQueueSinkCommand AddQueueSinkCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddCdcSinkCommand AddCdcSinkCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddSnowflakeEtlCommand AddSnowflakeEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddEmbeddingsGenerationCommand AddEmbeddingsGenerationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddGenAiCommand AddGenAiCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateRavenEtlCommand UpdateRavenEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateSqlEtlCommand UpdateSqlEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateOlapEtlCommand UpdateOlapEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateElasticSearchEtlCommand UpdateElasticSearchEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateQueueEtlCommand UpdateQueueEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateSnowflakeEtlCommand UpdateSnowflakeEtlCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateEmbeddingsGenerationCommand UpdateEmbeddingsGenerationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateGenAiCommand UpdateGenAiCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateEtlProcessStateCommand UpdateEtlProcessStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateExternalReplicationStateCommand UpdateExternalReplicationStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial ShardedUpdateExternalReplicationStateCommand ShardedUpdateExternalReplicationStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteOngoingTaskCommand DeleteOngoingTaskCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutRavenConnectionStringCommand PutRavenConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutSqlConnectionStringCommand PutSqlConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutOlapConnectionStringCommand PutOlapConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutElasticSearchConnectionStringCommand PutElasticSearchConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutQueueConnectionStringCommand PutQueueConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutSnowflakeConnectionStringCommand PutSnowflakeConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutAiConnectionStringCommand PutAiConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveRavenConnectionStringCommand RemoveRavenConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveSqlConnectionStringCommand RemoveSqlConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveOlapConnectionStringCommand RemoveOlapConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveElasticSearchConnectionStringCommand RemoveElasticSearchConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveQueueConnectionStringCommand RemoveQueueConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveSnowflakeConnectionStringCommand RemoveSnowflakeConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveAiConnectionStringCommand RemoveAiConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateSubscriptionClientConnectionTime UpdateSubscriptionClientConnectionTime(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateSnmpDatabasesMappingCommand UpdateSnmpDatabasesMappingCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateSnmpDatabaseIndexesMappingCommand UpdateSnmpDatabaseIndexesMappingCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveEtlProcessStateCommand RemoveEtlProcessStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutSortersCommand PutSortersCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteSorterCommand DeleteSorterCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutAnalyzersCommand PutAnalyzersCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteAnalyzerCommand DeleteAnalyzerCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateUnusedDatabaseIdsCommand UpdateUnusedDatabaseIdsCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial ToggleDatabasesStateCommand ToggleDatabasesStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutServerWideExternalReplicationCommand PutServerWideExternalReplicationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteServerWideTaskCommand DeleteServerWideTaskCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial ToggleServerWideTaskStateCommand ToggleServerWideTaskStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutServerWideAnalyzerCommand PutServerWideAnalyzerCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteServerWideAnalyzerCommand DeleteServerWideAnalyzerCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutServerWideSorterCommand PutServerWideSorterCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteServerWideSorterCommand DeleteServerWideSorterCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutServerWideConnectionStringCommand PutServerWideConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveServerWideConnectionStringCommand RemoveServerWideConnectionStringCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DelayBackupCommand DelayBackupCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditLockModeCommand EditLockModeCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditPostgreSqlConfigurationCommand EditPostgreSqlConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutDatabaseStudioConfigurationCommand PutDatabaseStudioConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutDatabaseSettingsCommand PutDatabaseSettingsCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutDatabaseClientConfigurationCommand PutDatabaseClientConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial PutIndexHistoryCommand PutIndexHistoryCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteIndexHistoryCommand DeleteIndexHistoryCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial StartBucketMigrationCommand StartBucketMigrationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial SourceMigrationSendCompletedCommand SourceMigrationSendCompletedCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DestinationMigrationConfirmCommand DestinationMigrationConfirmCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial SourceMigrationCleanupCommand SourceMigrationCleanupCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateServerPublishedUrlsCommand UpdateServerPublishedUrlsCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateQueueSinkCommand UpdateQueueSinkCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateQueueSinkProcessStateCommand UpdateQueueSinkProcessStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveQueueSinkProcessStateCommand RemoveQueueSinkProcessStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateCdcSinkCommand UpdateCdcSinkCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateCdcSinkProcessStateCommand UpdateCdcSinkProcessStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RemoveCdcSinkProcessStateCommand RemoveCdcSinkProcessStateCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateResponsibleNodeForTasksCommand UpdateResponsibleNodeForTasksCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddPrefixedShardingSettingCommand AddPrefixedShardingSettingCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeletePrefixedShardingSettingCommand DeletePrefixedShardingSettingCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdatePrefixedShardingSettingCommand UpdatePrefixedShardingSettingCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial RevisionsBinConfigurationCommand RevisionsBinConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial AddOrUpdateAiAgentCommand AddOrUpdateAiAgentCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial DeleteAiAgentCommand DeleteAiAgentCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial EditSchemaValidationConfigurationCommand EditSchemaValidationConfigurationCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateSnmpDatabaseEtlsMappingCommand UpdateSnmpDatabaseEtlsMappingCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateSnmpDatabaseAiTasksMappingCommand UpdateSnmpDatabaseAiTasksMappingCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial ModifyDatabaseSupportedFeaturesCommand ModifyDatabaseSupportedFeaturesCommand(BlittableJsonReaderObject json);

        [BlittableJsonDeserializer]
        private static partial UpdateSnmpDatabaseCdcSinksMappingCommand UpdateSnmpDatabaseCdcSinksMappingCommand(BlittableJsonReaderObject json);
    }
}

using System;
using Raven.Client.Documents.Commands;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.Analysis;
using Raven.Client.Documents.Indexes.Spatial;
using Raven.Client.Documents.Indexes.TimeSeries;
using Raven.Client.Documents.Indexes.Vector;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Client.Documents.Operations.Configuration;
using Raven.Client.Documents.Operations.ETL.Queue;
using Raven.Client.Documents.Operations.ETL.Snowflake;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Client.Documents.Operations.Expiration;
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Client.Documents.Operations.SchemaValidation;
using Raven.Client.Documents.Operations.TimeSeries;
using Raven.Client.Documents.Operations.TransactionsRecording;
using Raven.Client.Documents.Queries.Facets;
using Raven.Client.Documents.Queries.MoreLikeThis;
using Raven.Client.Documents.Queries.Sorting;
using Raven.Client.Documents.Replication.Messages;
using Raven.Client.Documents.Subscriptions;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Client.ServerWide.Operations.Certificates;
using Raven.Client.ServerWide.Operations.Configuration;
using Raven.Client.ServerWide.Operations.Integrations.PostgreSQL;
using Raven.Client.ServerWide.Operations.Logs;
using Raven.Client.ServerWide.Operations.Migration;
using Raven.Client.ServerWide.Operations.TrafficWatch;
using Raven.Client.ServerWide.Tcp;
using Raven.Server.Commercial;
using Raven.Server.Dashboard;
using Raven.Server.Dashboard.Cluster.Notifications.DatabaseNotifications;
using Raven.Server.Documents.Commands;
using Raven.Server.Documents.Commands.ETL;
using Raven.Server.Documents.Commands.Indexes;
using Raven.Server.Documents.Commands.OngoingTasks;
using Raven.Server.Documents.Commands.Replication;
using Raven.Server.Documents.Commands.Revisions;
using Raven.Server.Documents.Commands.Tombstones;
using Raven.Server.Documents.ETL.Providers.AI.Embeddings.Test;
using Raven.Server.Documents.ETL.Providers.AI.GenAi.Test;
using Raven.Server.Documents.ETL.Providers.ElasticSearch.Test;
using Raven.Server.Documents.ETL.Providers.OLAP.Test;
using Raven.Server.Documents.ETL.Providers.Queue.Test;
using Raven.Server.Documents.ETL.Providers.Raven.Test;
using Raven.Server.Documents.ETL.Providers.RelationalDatabase.Common;
using Raven.Server.Documents.Handlers;
using Raven.Server.Documents.AI.Settings;
using Raven.Server.Documents.Handlers.AI.Agents;
using Raven.Server.Documents.Handlers.Debugging;
using Raven.Server.Documents.Handlers.Processors.Replication;
using Raven.Server.Documents.Handlers.Processors.Subscriptions;
using Raven.Server.Documents.Indexes.Test;
using Raven.Server.Documents.Operations;
using Raven.Server.Documents.PeriodicBackup.Restore;
using Raven.Server.Documents.Queries;
using Raven.Server.Documents.CdcSink.Handlers;
using Raven.Server.Documents.QueueSink.Test;
using Raven.Server.Documents.Replication;
using Raven.Server.Documents.Replication.Stats;
using Raven.Server.Documents.Revisions;
using Raven.Server.Documents.Sharding.Handlers.ContinuationTokens;
using Raven.Server.Documents.Sharding.Operations;
using Raven.Server.Documents.Studio;
using Raven.Server.Documents.TcpHandlers;
using Raven.Server.EventListener;
using Raven.Server.NotificationCenter;
using Raven.Server.NotificationCenter.BackgroundWork;
using Raven.Server.NotificationCenter.Notifications.Server;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.BackgroundTasks;
using Raven.Server.ServerWide.Commands;
using Raven.Server.ServerWide.Maintenance;
using Raven.Server.Smuggler.Documents;
using Raven.Server.Smuggler.Documents.Data;
using Raven.Server.Smuggler.Migration;
using Raven.Server.SqlMigration.Model;
using Raven.Server.Utils;
using Raven.Server.Web.Studio;
using Raven.Server.Web.Studio.Processors;
using Raven.Server.Web.System;
using Raven.Server.Web.System.Processors.Studio;
using Sparrow.Json;
using BackupConfiguration = Raven.Client.Documents.Operations.Backups.BackupConfiguration;
using DatabasesInfo = Raven.Client.ServerWide.Operations.DatabasesInfo;
using FacetSetup = Raven.Client.Documents.Queries.Facets.FacetSetup;
using MigrationConfiguration = Raven.Server.Smuggler.Migration.MigrationConfiguration;
using StudioConfiguration = Raven.Client.Documents.Operations.Configuration.StudioConfiguration;

namespace Raven.Server.Json
{
    internal sealed partial class JsonDeserializationServer : JsonDeserializationBase
    {

        [JsonDeserializer]
        public static partial StartTransactionsRecordingOperation.Parameters StartTransactionsRecordingOperationParameters(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ServerWideDebugInfoPackageHandler.NodeDebugInfoRequestHeader NodeDebugInfoRequestHeader(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial DatabaseStatusReport DatabaseStatusReport(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial MaintenanceReport MaintenanceReport(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial DatabaseSmugglerOptionsServerSide DatabaseSmugglerOptions(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ReplicationMessageReply ReplicationMessageReply(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TcpConnectionHeaderResponse TcpConnectionHeaderResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ReplicationLatestEtagRequest ReplicationLatestEtagRequest(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ReplicationInitialRequest ReplicationInitialRequest(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ReplicationActiveConnectionsPreview ReplicationActiveConnectionsPreview(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ReplicationOutgoingReconnectionQueuePreview ReplicationOutgoingReconnectionQueuePreview(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ReplicationOutgoingsFailurePreview ReplicationOutgoingsFailurePreview(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ReplicationIncomingLastActivityTimePreview ReplicationIncomingLastActivityTimePreview(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ReplicationIncomingRejectionInfoPreview ReplicationIncomingRejectionInfoPreview(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial IncomingConnectionInfo ReplicationIncomingConnectionInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SubscriptionConnectionClientMessage SubscriptionConnectionClientMessage(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SubscriptionWorkerOptions SubscriptionConnectionOptions(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SubscriptionBatchesState SubscriptionBatchesState(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ConflictSolver ConflictSolver(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ConflictResolverAdvisor.MergeResult ConflictSolverMergeResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ScriptResolver ScriptResolver(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TestRelationalDatabaseEtlScript<SqlConnectionString, SqlEtlConfiguration> TestRelationalEtlScriptSql(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial TestRelationalDatabaseEtlScript<SnowflakeConnectionString, SnowflakeEtlConfiguration> TestRelationalEtlScriptSnowflake(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TestRavenEtlScript TestRavenEtlScript(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TestOlapEtlScript TestOlapEtlScript(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TestElasticSearchEtlScript TestElasticSearchEtlScript(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TestQueueEtlScript TestQueueEtlScript(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TestQueueSinkScript TestQueueSinkScript(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TestEmbeddingsGenerationScript TestEmbeddingsGenerationScript(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TestGenAiScript TestGenAiScript(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SubscriptionCreationOptions SubscriptionCreationParams(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SubscriptionUpdateOptions SubscriptionUpdateOptions(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SubscriptionTryout SubscriptionTryout(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial RevisionsConfiguration RevisionsConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial RevisionsCollectionConfiguration RevisionsCollectionConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ExpirationConfiguration ExpirationConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TimeSeriesConfiguration TimeSeriesConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial DocumentsCompressionConfiguration DocumentsCompressionConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial IndexDefinition IndexDefinition(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TimeSeriesIndexDefinition TimeSeriesIndexDefinition(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SegmentsSummary SegmentsSummary(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SorterDefinition SorterDefinition(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial PostgreSqlUser PostgreSqlUser(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AnalyzerDefinition AnalyzerDefinition(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AutoIndexDefinition AutoIndexDefinition(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial LegacyIndexDefinition LegacyIndexDefinition(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial FacetSetup FacetSetup(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LatestVersionCheck.VersionInfo LatestVersionCheckVersionInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial License License(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SetupSettings SetupSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LicenseInfo LicenseInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LicenseLimits LicenseLimits(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LeasedLicense LeasedLicense(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial RevertRevisionsRequest RevertRevisions(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial RevertDocumentsToRevisionsRequest RevertDocumentToRevision(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LicenseSupportInfo LicenseSupportInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial UserRegistrationInfo UserRegistrationInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial FeedbackForm FeedbackForm(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial CertificateDefinition CertificateDefinition(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial UserDomainsWithIps UserDomainsWithIps(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SetupInfo SetupInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ContinueSetupInfo ContinueSetupInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial UnsecuredSetupInfo UnsecuredSetupInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SourceSqlDatabase SourceSqlDatabase(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial RestoreSettings RestoreSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial CompactSettings CompactSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ClientConfiguration ClientConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial StudioConfiguration StudioConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial FooterStatistics FooterStatistics(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ServerWideStudioConfiguration ServerWideStudioConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial IndexQueryServerSide IndexQuery(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SingleDatabaseMigrationConfiguration SingleDatabaseMigrationConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial DatabasesMigrationConfiguration DatabasesMigrationConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial OfflineMigrationConfiguration OfflineMigrationConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial MigrationConfiguration MigrationConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LastEtagsInfo OperationState(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ImportInfo ImportInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial MoreLikeThisOptions MoreLikeThisOptions(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial FacetOptions FacetOptions(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ExtendedDatabaseInfo DatabaseInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ClusterTopologyChanged ClusterTopologyChanged(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ClusterTransactionCommand.ClusterTransactionDataCommand ClusterTransactionDataCommand(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ClusterTransactionCommand.ClusterTransactionOptions ClusterTransactionOptions(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial NodeConnectionTestResult NodeConnectionTestResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial SingleNodeDataDirectoryResult SingleNodeDataDirectoryResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AdminCpuCreditsHandler.CpuCredits CpuCredits(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial RavenServer.CpuCreditsResponse CpuCreditsResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LocalSettings LocalSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial S3Settings S3Settings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GlacierSettings GlacierSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial AzureSettings AzureSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GoogleCloudSettings GoogleCloudSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial FtpSettings FtpSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ServerStatistics ServerStatistics(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial CsvImportOptions CsvImportOptions(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial BuildNumber BuildNumber(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LicenseVersionInformation LicenseVersionInformation(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LegacySourceReplicationInformation LegacySourceReplicationInformation(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial BackupConfiguration BackupConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial PeriodicBackupConfiguration GetPeriodicBackupConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TestIndexParameters TestIndexParameters(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial AutoSpatialOptions AutoSpatialOptions(BlittableJsonReaderObject json);
        [JsonDeserializer]
        internal static partial AutoVectorOptions AutoVectorOptions(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial BlockingTombstoneDetails BlockingTombstoneDetails(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial WaitForIndexNotificationRequest WaitForIndexNotificationRequest(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetIndexErrorsCountCommand.IndexErrorsCount IndexErrorsCount(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LastChangeVectorForCollectionResult LastChangeVectorForCollectionResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ResolvedRevisions ResolvedRevisions(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial GetConflictsPreviewResult GetConflictResults(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial TermsQueryResultServerSide TermsQueryResult(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GetEtlTaskProgressCommand.EtlTaskProgressResponse EtlTaskProgressResponse(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial GetReplicationOngoingTasksProgressCommand.ReplicationTaskProgressResponse ReplicationTaskProgressResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GetOutgoingInternalReplicationProgressCommand.InternalReplicationTaskProgressResponse InternalReplicationTaskProgressResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GetPeriodicBackupTimersCommand.PeriodicBackupTimersResponse GetPeriodicBackupTimersCommandResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial NotificationCenterDatabaseStats NotificationCenterDatabaseStats(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial DatabasesInfo DatabasesInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial StudioDatabasesHandlerForGetDatabasesState.StudioDatabasesState StudioDatabasesState(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial BucketsResults BucketsResults(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial BucketInfo BucketInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial CleanupTombstonesCommand.Response CleanupTombstonesResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GetTombstonesStateCommand.Response GetTombstonesStateResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial SubscriptionConnectionsDetails SubscriptionConnectionsDetails(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial UpgradeInfoHandler.UpgradeInfoResponse UpgradeInfoResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial EventListenerToLog.EventListenerConfiguration EventListenerConfiguration(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial AttachmentHandler.MissingAttachmentInfo MissingAttachmentInfo(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LicenseHandler.SendFreeLicenseVerificationCodeRequest SendFreeLicenseVerificationCodeRequest(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LicenseHandler.DownloadFreeLicenseRequest DownloadFreeLicenseRequest(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial LicenseHandler.DownloadFreeLicenseResponse DownloadFreeLicenseResponse(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial OpenAiSettings OpenAiSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial AzureOpenAiSettings AzureOpenAiSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial OllamaSettings OllamaSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial EmbeddedSettings EmbeddedSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GoogleSettings GoogleSettings(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial VertexSettings VertexSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial HuggingFaceSettings HuggingFaceSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial MistralAiSettings MistralAiSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial AnthropicSettings AnthropicSettings(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial StudioTasksHandler.AiModelsRequest AiModelsRequest(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        internal static partial AiAgentProcessorForTestConversation.AiAgentTestRequest AiAgentTestRequest(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial DatabaseNotificationsSummaryRequestConfig NotificationsSummaryRequestConfig(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial AzureServiceBusConnectionSettings AzureServiceBusConnectionSettings(BlittableJsonReaderObject json);
        
        [JsonDeserializer]
        public static partial CdcSinkTaskState CdcSinkTaskState(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial AzureOpenAiShared.AzureOpenAiErrorHolder AzureOpenAiErrorHolder(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial GoogleChatCompletionProvider.GoogleErrorHolder GoogleErrorHolder(BlittableJsonReaderObject json);

        [JsonDeserializer]
        internal static partial OpenAiShared.OpenAiErrorHolder OpenAiErrorHolder(BlittableJsonReaderObject json);

        [JsonDeserializer]
        public static partial ShardedPagingContinuation ShardedPagingContinuation(BlittableJsonReaderObject json);

        public sealed partial class Parameters
        {
            private Parameters()
            {
            }

            [JsonDeserializer]
            public static partial DeleteDatabasesOperation.Parameters DeleteDatabasesParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial ReorderDatabaseMembersOperation.Parameters MembersOrder(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial ToggleDatabasesStateOperation.Parameters DisableDatabaseToggleParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial SetIndexesLockOperation.Parameters SetIndexLockParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial SetIndexesPriorityOperation.Parameters SetIndexPriorityParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial SetLogsConfigurationOperation.Parameters SetLogsConfigurationParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial DeleteRevisionsOperation.Parameters DeleteRevisionsParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial UpdateUnusedDatabasesOperation.Parameters UnusedDatabaseParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial ValidateUnusedIdsCommand.Parameters ValidateUnusedIdsParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial ConfigureTimeSeriesValueNamesOperation.Parameters TimeSeriesValueNamesParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial SetDatabasesLockOperation.Parameters SetDatabaseLockParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial PutTrafficWatchConfigurationOperation.Parameters PutTrafficWatchConfigurationParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial ModifyDatabaseSupportedFeaturesCommand.Parameters ModifyDatabaseSupportedFeaturesParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial EnforceRevisionsConfigurationOperation.Parameters EnforceRevisionsConfigurationOperationParameters(BlittableJsonReaderObject json);

            [JsonDeserializer]
            public static partial AdoptOrphanedRevisionsOperation.Parameters AdoptOrphanedRevisionsConfigurationOperationParameters(BlittableJsonReaderObject json);
            [JsonDeserializer]
            public static partial StartSchemaValidationOperation.Parameters ValidateSchemaOperationParameters(BlittableJsonReaderObject json);
        }
    }
}

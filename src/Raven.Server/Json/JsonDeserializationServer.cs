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
using Raven.Server.Documents.Handlers.AI.Agents;
using Raven.Server.Documents.Handlers.Debugging;
using Raven.Server.Documents.Handlers.Processors.Replication;
using Raven.Server.Documents.Handlers.Processors.Subscriptions;
using Raven.Server.Documents.Indexes.Test;
using Raven.Server.Documents.Operations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Documents.PeriodicBackup.Restore;
using Raven.Server.Documents.Queries;
using Raven.Server.Documents.CdcSink.Handlers;
using Raven.Server.Documents.QueueSink.Test;
using Raven.Server.Documents.Replication;
using Raven.Server.Documents.Replication.Stats;
using Raven.Server.Documents.Revisions;
using Raven.Server.Documents.Sharding.Operations;
using Raven.Server.Documents.Studio;
using Raven.Server.Documents.TcpHandlers;
using Raven.Server.EventListener;
using Raven.Server.NotificationCenter;
using Raven.Server.NotificationCenter.BackgroundWork;
using Raven.Server.NotificationCenter.Notifications.Server;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.BackgroundTasks;
using Raven.Server.ServerWide.Backups.Upcoming;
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
    internal sealed class JsonDeserializationServer : JsonDeserializationBase
    {

        public static readonly Func<BlittableJsonReaderObject, StartTransactionsRecordingOperation.Parameters> StartTransactionsRecordingOperationParameters = GenerateJsonDeserializationRoutine<StartTransactionsRecordingOperation.Parameters>();

        public static readonly Func<BlittableJsonReaderObject, ServerWideDebugInfoPackageHandler.NodeDebugInfoRequestHeader> NodeDebugInfoRequestHeader = GenerateJsonDeserializationRoutine<ServerWideDebugInfoPackageHandler.NodeDebugInfoRequestHeader>();

        public static readonly Func<BlittableJsonReaderObject, DatabaseStatusReport> DatabaseStatusReport = GenerateJsonDeserializationRoutine<DatabaseStatusReport>();

        public static readonly Func<BlittableJsonReaderObject, MaintenanceReport> MaintenanceReport = GenerateJsonDeserializationRoutine<MaintenanceReport>();

        public static readonly Func<BlittableJsonReaderObject, DatabaseSmugglerOptionsServerSide> DatabaseSmugglerOptions = GenerateJsonDeserializationRoutine<DatabaseSmugglerOptionsServerSide>();

        public static readonly Func<BlittableJsonReaderObject, ReplicationMessageReply> ReplicationMessageReply = GenerateJsonDeserializationRoutine<ReplicationMessageReply>();

        public static readonly Func<BlittableJsonReaderObject, TcpConnectionHeaderResponse> TcpConnectionHeaderResponse = GenerateJsonDeserializationRoutine<TcpConnectionHeaderResponse>();

        public static readonly Func<BlittableJsonReaderObject, ReplicationLatestEtagRequest> ReplicationLatestEtagRequest = GenerateJsonDeserializationRoutine<ReplicationLatestEtagRequest>();

        public static readonly Func<BlittableJsonReaderObject, ReplicationInitialRequest> ReplicationInitialRequest = GenerateJsonDeserializationRoutine<ReplicationInitialRequest>();

        public static readonly Func<BlittableJsonReaderObject, ReplicationActiveConnectionsPreview> ReplicationActiveConnectionsPreview = GenerateJsonDeserializationRoutine<ReplicationActiveConnectionsPreview>();

        public static readonly Func<BlittableJsonReaderObject, ReplicationOutgoingReconnectionQueuePreview> ReplicationOutgoingReconnectionQueuePreview = GenerateJsonDeserializationRoutine<ReplicationOutgoingReconnectionQueuePreview>();

        public static readonly Func<BlittableJsonReaderObject, ReplicationOutgoingsFailurePreview> ReplicationOutgoingsFailurePreview = GenerateJsonDeserializationRoutine<ReplicationOutgoingsFailurePreview>();

        public static readonly Func<BlittableJsonReaderObject, ReplicationIncomingLastActivityTimePreview> ReplicationIncomingLastActivityTimePreview = GenerateJsonDeserializationRoutine<ReplicationIncomingLastActivityTimePreview>();

        public static readonly Func<BlittableJsonReaderObject, ReplicationIncomingRejectionInfoPreview> ReplicationIncomingRejectionInfoPreview = GenerateJsonDeserializationRoutine<ReplicationIncomingRejectionInfoPreview>();

        public static readonly Func<BlittableJsonReaderObject, IncomingConnectionInfo> ReplicationIncomingConnectionInfo = GenerateJsonDeserializationRoutine<IncomingConnectionInfo>();

        public static readonly Func<BlittableJsonReaderObject, SubscriptionConnectionClientMessage> SubscriptionConnectionClientMessage = GenerateJsonDeserializationRoutine<SubscriptionConnectionClientMessage>();

        public static readonly Func<BlittableJsonReaderObject, SubscriptionWorkerOptions> SubscriptionConnectionOptions = GenerateJsonDeserializationRoutine<SubscriptionWorkerOptions>();

        public static readonly Func<BlittableJsonReaderObject, SubscriptionBatchesState> SubscriptionBatchesState = GenerateJsonDeserializationRoutine<SubscriptionBatchesState>();

        public static readonly Func<BlittableJsonReaderObject, ConflictSolver> ConflictSolver = GenerateJsonDeserializationRoutine<ConflictSolver>();

        public static readonly Func<BlittableJsonReaderObject, ConflictResolverAdvisor.MergeResult> ConflictSolverMergeResult = GenerateJsonDeserializationRoutine<ConflictResolverAdvisor.MergeResult>();

        public static readonly Func<BlittableJsonReaderObject, ScriptResolver> ScriptResolver = GenerateJsonDeserializationRoutine<ScriptResolver>();

        public static readonly Func<BlittableJsonReaderObject, TestRelationalDatabaseEtlScript<SqlConnectionString, SqlEtlConfiguration>> TestRelationalEtlScriptSql = GenerateJsonDeserializationRoutine<TestRelationalDatabaseEtlScript<SqlConnectionString, SqlEtlConfiguration>>();
        
        public static readonly Func<BlittableJsonReaderObject, TestRelationalDatabaseEtlScript<SnowflakeConnectionString, SnowflakeEtlConfiguration>> TestRelationalEtlScriptSnowflake = GenerateJsonDeserializationRoutine<TestRelationalDatabaseEtlScript<SnowflakeConnectionString, SnowflakeEtlConfiguration>>();

        public static readonly Func<BlittableJsonReaderObject, TestRavenEtlScript> TestRavenEtlScript = GenerateJsonDeserializationRoutine<TestRavenEtlScript>();

        public static readonly Func<BlittableJsonReaderObject, TestOlapEtlScript> TestOlapEtlScript = GenerateJsonDeserializationRoutine<TestOlapEtlScript>();

        public static readonly Func<BlittableJsonReaderObject, TestElasticSearchEtlScript> TestElasticSearchEtlScript = GenerateJsonDeserializationRoutine<TestElasticSearchEtlScript>();

        public static readonly Func<BlittableJsonReaderObject, TestQueueEtlScript> TestQueueEtlScript = GenerateJsonDeserializationRoutine<TestQueueEtlScript>();

        public static readonly Func<BlittableJsonReaderObject, TestQueueSinkScript> TestQueueSinkScript = GenerateJsonDeserializationRoutine<TestQueueSinkScript>();

        public static readonly Func<BlittableJsonReaderObject, TestEmbeddingsGenerationScript> TestEmbeddingsGenerationScript = GenerateJsonDeserializationRoutine<TestEmbeddingsGenerationScript>();

        public static readonly Func<BlittableJsonReaderObject, TestGenAiScript> TestGenAiScript = GenerateJsonDeserializationRoutine<TestGenAiScript>();

        public static readonly Func<BlittableJsonReaderObject, SubscriptionCreationOptions> SubscriptionCreationParams = GenerateJsonDeserializationRoutine<SubscriptionCreationOptions>();

        public static readonly Func<BlittableJsonReaderObject, SubscriptionUpdateOptions> SubscriptionUpdateOptions = GenerateJsonDeserializationRoutine<SubscriptionUpdateOptions>();

        public static readonly Func<BlittableJsonReaderObject, SubscriptionTryout> SubscriptionTryout = GenerateJsonDeserializationRoutine<SubscriptionTryout>();

        public static readonly Func<BlittableJsonReaderObject, RevisionsConfiguration> RevisionsConfiguration = GenerateJsonDeserializationRoutine<RevisionsConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, RevisionsCollectionConfiguration> RevisionsCollectionConfiguration = GenerateJsonDeserializationRoutine<RevisionsCollectionConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, ExpirationConfiguration> ExpirationConfiguration = GenerateJsonDeserializationRoutine<ExpirationConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, TimeSeriesConfiguration> TimeSeriesConfiguration = GenerateJsonDeserializationRoutine<TimeSeriesConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, DocumentsCompressionConfiguration> DocumentsCompressionConfiguration = GenerateJsonDeserializationRoutine<DocumentsCompressionConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, IndexDefinition> IndexDefinition = GenerateJsonDeserializationRoutine<IndexDefinition>();

        public static readonly Func<BlittableJsonReaderObject, TimeSeriesIndexDefinition> TimeSeriesIndexDefinition = GenerateJsonDeserializationRoutine<TimeSeriesIndexDefinition>();

        public static readonly Func<BlittableJsonReaderObject, SegmentsSummary> SegmentsSummary = GenerateJsonDeserializationRoutine<SegmentsSummary>();

        public static readonly Func<BlittableJsonReaderObject, SorterDefinition> SorterDefinition = GenerateJsonDeserializationRoutine<SorterDefinition>();

        public static readonly Func<BlittableJsonReaderObject, PostgreSqlUser> PostgreSqlUser = GenerateJsonDeserializationRoutine<PostgreSqlUser>();

        public static readonly Func<BlittableJsonReaderObject, AnalyzerDefinition> AnalyzerDefinition = GenerateJsonDeserializationRoutine<AnalyzerDefinition>();

        public static readonly Func<BlittableJsonReaderObject, AutoIndexDefinition> AutoIndexDefinition = GenerateJsonDeserializationRoutine<AutoIndexDefinition>();

        internal static readonly Func<BlittableJsonReaderObject, LegacyIndexDefinition> LegacyIndexDefinition = GenerateJsonDeserializationRoutine<LegacyIndexDefinition>();

        public static readonly Func<BlittableJsonReaderObject, FacetSetup> FacetSetup = GenerateJsonDeserializationRoutine<FacetSetup>();

        public static readonly Func<BlittableJsonReaderObject, LatestVersionCheck.VersionInfo> LatestVersionCheckVersionInfo = GenerateJsonDeserializationRoutine<LatestVersionCheck.VersionInfo>();

        public static readonly Func<BlittableJsonReaderObject, License> License = GenerateJsonDeserializationRoutine<License>();

        public static readonly Func<BlittableJsonReaderObject, SetupSettings> SetupSettings = GenerateJsonDeserializationRoutine<SetupSettings>();

        public static readonly Func<BlittableJsonReaderObject, LicenseInfo> LicenseInfo = GenerateJsonDeserializationRoutine<LicenseInfo>();

        public static readonly Func<BlittableJsonReaderObject, LicenseLimits> LicenseLimits = GenerateJsonDeserializationRoutine<LicenseLimits>();

        public static readonly Func<BlittableJsonReaderObject, LeasedLicense> LeasedLicense = GenerateJsonDeserializationRoutine<LeasedLicense>();

        public static readonly Func<BlittableJsonReaderObject, RevertRevisionsRequest> RevertRevisions = GenerateJsonDeserializationRoutine<RevertRevisionsRequest>();

        public static readonly Func<BlittableJsonReaderObject, RevertDocumentsToRevisionsRequest> RevertDocumentToRevision = GenerateJsonDeserializationRoutine<RevertDocumentsToRevisionsRequest>();

        public static readonly Func<BlittableJsonReaderObject, LicenseSupportInfo> LicenseSupportInfo = GenerateJsonDeserializationRoutine<LicenseSupportInfo>();

        public static readonly Func<BlittableJsonReaderObject, UserRegistrationInfo> UserRegistrationInfo = GenerateJsonDeserializationRoutine<UserRegistrationInfo>();

        public static readonly Func<BlittableJsonReaderObject, FeedbackForm> FeedbackForm = GenerateJsonDeserializationRoutine<FeedbackForm>();

        public static readonly Func<BlittableJsonReaderObject, CertificateDefinition> CertificateDefinition = GenerateJsonDeserializationRoutine<CertificateDefinition>();

        public static readonly Func<BlittableJsonReaderObject, UserDomainsWithIps> UserDomainsWithIps = GenerateJsonDeserializationRoutine<UserDomainsWithIps>();

        public static readonly Func<BlittableJsonReaderObject, SetupInfo> SetupInfo = GenerateJsonDeserializationRoutine<SetupInfo>();

        public static readonly Func<BlittableJsonReaderObject, ContinueSetupInfo> ContinueSetupInfo = GenerateJsonDeserializationRoutine<ContinueSetupInfo>();

        public static readonly Func<BlittableJsonReaderObject, UnsecuredSetupInfo> UnsecuredSetupInfo = GenerateJsonDeserializationRoutine<UnsecuredSetupInfo>();

        public static readonly Func<BlittableJsonReaderObject, SourceSqlDatabase> SourceSqlDatabase = GenerateJsonDeserializationRoutine<SourceSqlDatabase>();

        public static readonly Func<BlittableJsonReaderObject, RestoreSettings> RestoreSettings = GenerateJsonDeserializationRoutine<RestoreSettings>();

        public static readonly Func<BlittableJsonReaderObject, CompactSettings> CompactSettings = GenerateJsonDeserializationRoutine<CompactSettings>();

        public static readonly Func<BlittableJsonReaderObject, ClientConfiguration> ClientConfiguration = GenerateJsonDeserializationRoutine<ClientConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, StudioConfiguration> StudioConfiguration = GenerateJsonDeserializationRoutine<StudioConfiguration>();

        internal static readonly Func<BlittableJsonReaderObject, FooterStatistics> FooterStatistics = GenerateJsonDeserializationRoutine<FooterStatistics>();

        public static readonly Func<BlittableJsonReaderObject, ServerWideStudioConfiguration> ServerWideStudioConfiguration = GenerateJsonDeserializationRoutine<ServerWideStudioConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, IndexQueryServerSide> IndexQuery = GenerateJsonDeserializationRoutine<IndexQueryServerSide>();

        public static readonly Func<BlittableJsonReaderObject, SingleDatabaseMigrationConfiguration> SingleDatabaseMigrationConfiguration = GenerateJsonDeserializationRoutine<SingleDatabaseMigrationConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, DatabasesMigrationConfiguration> DatabasesMigrationConfiguration = GenerateJsonDeserializationRoutine<DatabasesMigrationConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, OfflineMigrationConfiguration> OfflineMigrationConfiguration = GenerateJsonDeserializationRoutine<OfflineMigrationConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, MigrationConfiguration> MigrationConfiguration = GenerateJsonDeserializationRoutine<MigrationConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, LastEtagsInfo> OperationState = GenerateJsonDeserializationRoutine<LastEtagsInfo>();

        public static readonly Func<BlittableJsonReaderObject, ImportInfo> ImportInfo = GenerateJsonDeserializationRoutine<ImportInfo>();

        public static readonly Func<BlittableJsonReaderObject, MoreLikeThisOptions> MoreLikeThisOptions = GenerateJsonDeserializationRoutine<MoreLikeThisOptions>();

        public static readonly Func<BlittableJsonReaderObject, FacetOptions> FacetOptions = GenerateJsonDeserializationRoutine<FacetOptions>();

        public static readonly Func<BlittableJsonReaderObject, ExtendedDatabaseInfo> DatabaseInfo = GenerateJsonDeserializationRoutine<ExtendedDatabaseInfo>();

        public static readonly Func<BlittableJsonReaderObject, ClusterTopologyChanged> ClusterTopologyChanged = GenerateJsonDeserializationRoutine<ClusterTopologyChanged>();

        public static readonly Func<BlittableJsonReaderObject, ClusterTransactionCommand.ClusterTransactionDataCommand> ClusterTransactionDataCommand = GenerateJsonDeserializationRoutine<ClusterTransactionCommand.ClusterTransactionDataCommand>();

        public static readonly Func<BlittableJsonReaderObject, ClusterTransactionCommand.ClusterTransactionOptions> ClusterTransactionOptions = GenerateJsonDeserializationRoutine<ClusterTransactionCommand.ClusterTransactionOptions>();

        public static readonly Func<BlittableJsonReaderObject, NodeConnectionTestResult> NodeConnectionTestResult = GenerateJsonDeserializationRoutine<NodeConnectionTestResult>();

        public static readonly Func<BlittableJsonReaderObject, SingleNodeDataDirectoryResult> SingleNodeDataDirectoryResult = GenerateJsonDeserializationRoutine<SingleNodeDataDirectoryResult>();

        public static readonly Func<BlittableJsonReaderObject, AdminCpuCreditsHandler.CpuCredits> CpuCredits = GenerateJsonDeserializationRoutine<AdminCpuCreditsHandler.CpuCredits>();

        public static readonly Func<BlittableJsonReaderObject, RavenServer.CpuCreditsResponse> CpuCreditsResponse = GenerateJsonDeserializationRoutine<RavenServer.CpuCreditsResponse>();

        public static readonly Func<BlittableJsonReaderObject, LocalSettings> LocalSettings = GenerateJsonDeserializationRoutine<LocalSettings>();

        public static readonly Func<BlittableJsonReaderObject, S3Settings> S3Settings = GenerateJsonDeserializationRoutine<S3Settings>();

        public static readonly Func<BlittableJsonReaderObject, GlacierSettings> GlacierSettings = GenerateJsonDeserializationRoutine<GlacierSettings>();

        public static readonly Func<BlittableJsonReaderObject, AzureSettings> AzureSettings = GenerateJsonDeserializationRoutine<AzureSettings>();

        public static readonly Func<BlittableJsonReaderObject, GoogleCloudSettings> GoogleCloudSettings = GenerateJsonDeserializationRoutine<GoogleCloudSettings>();

        public static readonly Func<BlittableJsonReaderObject, FtpSettings> FtpSettings = GenerateJsonDeserializationRoutine<FtpSettings>();

        public static readonly Func<BlittableJsonReaderObject, ServerStatistics> ServerStatistics = GenerateJsonDeserializationRoutine<ServerStatistics>();

        public static readonly Func<BlittableJsonReaderObject, CsvImportOptions> CsvImportOptions = GenerateJsonDeserializationRoutine<CsvImportOptions>();

        public static readonly Func<BlittableJsonReaderObject, BuildNumber> BuildNumber = GenerateJsonDeserializationRoutine<BuildNumber>();

        public static readonly Func<BlittableJsonReaderObject, LicenseVersionInformation> LicenseVersionInformation = GenerateJsonDeserializationRoutine<LicenseVersionInformation>();

        public static readonly Func<BlittableJsonReaderObject, LegacySourceReplicationInformation> LegacySourceReplicationInformation = GenerateJsonDeserializationRoutine<LegacySourceReplicationInformation>();

        public static readonly Func<BlittableJsonReaderObject, BackupConfiguration> BackupConfiguration = GenerateJsonDeserializationRoutine<BackupConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, PeriodicBackupConfiguration> GetPeriodicBackupConfiguration = GenerateJsonDeserializationRoutine<PeriodicBackupConfiguration>();

        public static readonly Func<BlittableJsonReaderObject, BackupHistory> BackupHistory = GenerateJsonDeserializationRoutine<BackupHistory>();

        public static readonly Func<BlittableJsonReaderObject, BackupHistoryTimeline> BackupHistoryTimeline = GenerateJsonDeserializationRoutine<BackupHistoryTimeline>();

        public static readonly Func<BlittableJsonReaderObject, BackupHistoryRequest> BackupHistoryRequest = GenerateJsonDeserializationRoutine<BackupHistoryRequest>();

        public static readonly Func<BlittableJsonReaderObject, BackupHistoryTimelineRequest> BackupHistoryTimelineRequest = GenerateJsonDeserializationRoutine<BackupHistoryTimelineRequest>();

        public static readonly Func<BlittableJsonReaderObject, UpcomingBackupsRequest> UpcomingBackupsRequest = GenerateJsonDeserializationRoutine<UpcomingBackupsRequest>();

        public static readonly Func<BlittableJsonReaderObject, UpcomingBackupsTimelineRequest> UpcomingBackupsTimelineRequest = GenerateJsonDeserializationRoutine<UpcomingBackupsTimelineRequest>();

        public static readonly Func<BlittableJsonReaderObject, UpcomingBackups> UpcomingBackups = GenerateJsonDeserializationRoutine<UpcomingBackups>();

        public static readonly Func<BlittableJsonReaderObject, UpcomingBackupsTimeline> UpcomingBackupsTimeline = GenerateJsonDeserializationRoutine<UpcomingBackupsTimeline>();

        public static readonly Func<BlittableJsonReaderObject, TestIndexParameters> TestIndexParameters = GenerateJsonDeserializationRoutine<TestIndexParameters>();

        internal static readonly Func<BlittableJsonReaderObject, AutoSpatialOptions> AutoSpatialOptions = GenerateJsonDeserializationRoutine<AutoSpatialOptions>();
        internal static readonly Func<BlittableJsonReaderObject, AutoVectorOptions> AutoVectorOptions = GenerateJsonDeserializationRoutine<AutoVectorOptions>();

        public static readonly Func<BlittableJsonReaderObject, BlockingTombstoneDetails> BlockingTombstoneDetails = GenerateJsonDeserializationRoutine<BlockingTombstoneDetails>();

        public static readonly Func<BlittableJsonReaderObject, WaitForIndexNotificationRequest> WaitForIndexNotificationRequest = GenerateJsonDeserializationRoutine<WaitForIndexNotificationRequest>();

        public static readonly Func<BlittableJsonReaderObject, GetIndexErrorsCountCommand.IndexErrorsCount> IndexErrorsCount = GenerateJsonDeserializationRoutine<GetIndexErrorsCountCommand.IndexErrorsCount>();

        public static readonly Func<BlittableJsonReaderObject, LastChangeVectorForCollectionResult> LastChangeVectorForCollectionResult = GenerateJsonDeserializationRoutine<LastChangeVectorForCollectionResult>();

        public static readonly Func<BlittableJsonReaderObject, ResolvedRevisions> ResolvedRevisions = GenerateJsonDeserializationRoutine<ResolvedRevisions>();

        public static readonly Func<BlittableJsonReaderObject, GetConflictsPreviewResult> GetConflictResults = GenerateJsonDeserializationRoutine<GetConflictsPreviewResult>();

        public static readonly Func<BlittableJsonReaderObject, TermsQueryResultServerSide> TermsQueryResult = GenerateJsonDeserializationRoutine<TermsQueryResultServerSide>();

        internal static readonly Func<BlittableJsonReaderObject, GetEtlTaskProgressCommand.EtlTaskProgressResponse> EtlTaskProgressResponse = GenerateJsonDeserializationRoutine<GetEtlTaskProgressCommand.EtlTaskProgressResponse>();
        
        internal static readonly Func<BlittableJsonReaderObject, GetReplicationOngoingTasksProgressCommand.ReplicationTaskProgressResponse> ReplicationTaskProgressResponse = GenerateJsonDeserializationRoutine<GetReplicationOngoingTasksProgressCommand.ReplicationTaskProgressResponse>();

        internal static readonly Func<BlittableJsonReaderObject, GetOutgoingInternalReplicationProgressCommand.InternalReplicationTaskProgressResponse> InternalReplicationTaskProgressResponse = GenerateJsonDeserializationRoutine<GetOutgoingInternalReplicationProgressCommand.InternalReplicationTaskProgressResponse>();

        internal static readonly Func<BlittableJsonReaderObject, GetPeriodicBackupScheduleCommand.PeriodicBackupScheduleResponse> GetPeriodicBackupScheduleCommandResponse = GenerateJsonDeserializationRoutine<GetPeriodicBackupScheduleCommand.PeriodicBackupScheduleResponse>();

        internal static readonly Func<BlittableJsonReaderObject, NotificationCenterDatabaseStats> NotificationCenterDatabaseStats = GenerateJsonDeserializationRoutine<NotificationCenterDatabaseStats>();

        internal static readonly Func<BlittableJsonReaderObject, DatabasesInfo> DatabasesInfo = GenerateJsonDeserializationRoutine<DatabasesInfo>();

        internal static readonly Func<BlittableJsonReaderObject, StudioDatabasesHandlerForGetDatabasesState.StudioDatabasesState> StudioDatabasesState = GenerateJsonDeserializationRoutine<StudioDatabasesHandlerForGetDatabasesState.StudioDatabasesState>();

        internal static readonly Func<BlittableJsonReaderObject, BucketsResults> BucketsResults = GenerateJsonDeserializationRoutine<BucketsResults>();

        internal static readonly Func<BlittableJsonReaderObject, BucketInfo> BucketInfo = GenerateJsonDeserializationRoutine<BucketInfo>();

        internal static readonly Func<BlittableJsonReaderObject, CleanupTombstonesCommand.Response> CleanupTombstonesResponse = GenerateJsonDeserializationRoutine<CleanupTombstonesCommand.Response>();

        internal static readonly Func<BlittableJsonReaderObject, GetTombstonesStateCommand.Response> GetTombstonesStateResponse = GenerateJsonDeserializationRoutine<GetTombstonesStateCommand.Response>();

        internal static readonly Func<BlittableJsonReaderObject, SubscriptionConnectionsDetails> SubscriptionConnectionsDetails = GenerateJsonDeserializationRoutine<SubscriptionConnectionsDetails>();

        internal static readonly Func<BlittableJsonReaderObject, UpgradeInfoHandler.UpgradeInfoResponse> UpgradeInfoResponse = GenerateJsonDeserializationRoutine<UpgradeInfoHandler.UpgradeInfoResponse>();

        internal static readonly Func<BlittableJsonReaderObject, EventListenerToLog.EventListenerConfiguration> EventListenerConfiguration = GenerateJsonDeserializationRoutine<EventListenerToLog.EventListenerConfiguration>();

        internal static readonly Func<BlittableJsonReaderObject, AttachmentHandler.MissingAttachmentInfo> MissingAttachmentInfo = GenerateJsonDeserializationRoutine<AttachmentHandler.MissingAttachmentInfo>();

        public static readonly Func<BlittableJsonReaderObject, LicenseHandler.SendFreeLicenseVerificationCodeRequest> SendFreeLicenseVerificationCodeRequest = GenerateJsonDeserializationRoutine<LicenseHandler.SendFreeLicenseVerificationCodeRequest>();

        public static readonly Func<BlittableJsonReaderObject, LicenseHandler.DownloadFreeLicenseRequest> DownloadFreeLicenseRequest = GenerateJsonDeserializationRoutine<LicenseHandler.DownloadFreeLicenseRequest>();

        public static readonly Func<BlittableJsonReaderObject, LicenseHandler.DownloadFreeLicenseResponse> DownloadFreeLicenseResponse = GenerateJsonDeserializationRoutine<LicenseHandler.DownloadFreeLicenseResponse>();

        internal static readonly Func<BlittableJsonReaderObject, OpenAiSettings> OpenAiSettings = GenerateJsonDeserializationRoutine<OpenAiSettings>();

        internal static readonly Func<BlittableJsonReaderObject, AzureOpenAiSettings> AzureOpenAiSettings = GenerateJsonDeserializationRoutine<AzureOpenAiSettings>();

        internal static readonly Func<BlittableJsonReaderObject, OllamaSettings> OllamaSettings = GenerateJsonDeserializationRoutine<OllamaSettings>();

        internal static readonly Func<BlittableJsonReaderObject, EmbeddedSettings> EmbeddedSettings = GenerateJsonDeserializationRoutine<EmbeddedSettings>();

        internal static readonly Func<BlittableJsonReaderObject, GoogleSettings> GoogleSettings = GenerateJsonDeserializationRoutine<GoogleSettings>();
        
        internal static readonly Func<BlittableJsonReaderObject, VertexSettings> VertexSettings = GenerateJsonDeserializationRoutine<VertexSettings>();

        internal static readonly Func<BlittableJsonReaderObject, HuggingFaceSettings> HuggingFaceSettings = GenerateJsonDeserializationRoutine<HuggingFaceSettings>();

        internal static readonly Func<BlittableJsonReaderObject, MistralAiSettings> MistralAiSettings = GenerateJsonDeserializationRoutine<MistralAiSettings>();

        internal static readonly Func<BlittableJsonReaderObject, AnthropicSettings> AnthropicSettings = GenerateJsonDeserializationRoutine<AnthropicSettings>();

        internal static readonly Func<BlittableJsonReaderObject, StudioTasksHandler.AiModelsRequest> AiModelsRequest = GenerateJsonDeserializationRoutine<StudioTasksHandler.AiModelsRequest>();
        
        internal static readonly Func<BlittableJsonReaderObject, AiAgentProcessorForTestConversation.AiAgentTestRequest> AiAgentTestRequest = GenerateJsonDeserializationRoutine<AiAgentProcessorForTestConversation.AiAgentTestRequest>();

        internal static readonly Func<BlittableJsonReaderObject, DatabaseNotificationsSummaryRequestConfig> NotificationsSummaryRequestConfig = GenerateJsonDeserializationRoutine<DatabaseNotificationsSummaryRequestConfig>();

        internal static readonly Func<BlittableJsonReaderObject, AzureServiceBusConnectionSettings> AzureServiceBusConnectionSettings = GenerateJsonDeserializationRoutine<AzureServiceBusConnectionSettings>();
        
        public static readonly Func<BlittableJsonReaderObject, CdcSinkTaskState> CdcSinkTaskState = GenerateJsonDeserializationRoutine<CdcSinkTaskState>();

        public sealed class Parameters
        {
            private Parameters()
            {
            }

            public static readonly Func<BlittableJsonReaderObject, DeleteDatabasesOperation.Parameters> DeleteDatabasesParameters = GenerateJsonDeserializationRoutine<DeleteDatabasesOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, ReorderDatabaseMembersOperation.Parameters> MembersOrder = GenerateJsonDeserializationRoutine<ReorderDatabaseMembersOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, ToggleDatabasesStateOperation.Parameters> DisableDatabaseToggleParameters = GenerateJsonDeserializationRoutine<ToggleDatabasesStateOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, SetIndexesLockOperation.Parameters> SetIndexLockParameters = GenerateJsonDeserializationRoutine<SetIndexesLockOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, SetIndexesPriorityOperation.Parameters> SetIndexPriorityParameters = GenerateJsonDeserializationRoutine<SetIndexesPriorityOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, SetLogsConfigurationOperation.Parameters> SetLogsConfigurationParameters = GenerateJsonDeserializationRoutine<SetLogsConfigurationOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, DeleteRevisionsOperation.Parameters> DeleteRevisionsParameters = GenerateJsonDeserializationRoutine<DeleteRevisionsOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, UpdateUnusedDatabasesOperation.Parameters> UnusedDatabaseParameters = GenerateJsonDeserializationRoutine<UpdateUnusedDatabasesOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, ValidateUnusedIdsCommand.Parameters> ValidateUnusedIdsParameters = GenerateJsonDeserializationRoutine<ValidateUnusedIdsCommand.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, ConfigureTimeSeriesValueNamesOperation.Parameters> TimeSeriesValueNamesParameters = GenerateJsonDeserializationRoutine<ConfigureTimeSeriesValueNamesOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, SetDatabasesLockOperation.Parameters> SetDatabaseLockParameters = GenerateJsonDeserializationRoutine<SetDatabasesLockOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, PutTrafficWatchConfigurationOperation.Parameters> PutTrafficWatchConfigurationParameters = GenerateJsonDeserializationRoutine<PutTrafficWatchConfigurationOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, ModifyDatabaseSupportedFeaturesCommand.Parameters> ModifyDatabaseSupportedFeaturesParameters = GenerateJsonDeserializationRoutine<ModifyDatabaseSupportedFeaturesCommand.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, EnforceRevisionsConfigurationOperation.Parameters> EnforceRevisionsConfigurationOperationParameters = GenerateJsonDeserializationRoutine<EnforceRevisionsConfigurationOperation.Parameters>();

            public static readonly Func<BlittableJsonReaderObject, AdoptOrphanedRevisionsOperation.Parameters> AdoptOrphanedRevisionsConfigurationOperationParameters = GenerateJsonDeserializationRoutine<AdoptOrphanedRevisionsOperation.Parameters>();
            public static readonly Func<BlittableJsonReaderObject, StartSchemaValidationOperation.Parameters> ValidateSchemaOperationParameters = GenerateJsonDeserializationRoutine<StartSchemaValidationOperation.Parameters>();
        }
    }
}

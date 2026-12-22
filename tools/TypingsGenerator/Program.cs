using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client;
using Raven.Client.Documents.Changes;
using Raven.Client.Documents.Commands;
using Raven.Client.Documents.Commands.Batches;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.Analysis;
using Raven.Client.Documents.Indexes.Spatial;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.AI;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.AI.Agents;
using Raven.Client.Documents.Operations.Attachments;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.CompareExchange;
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
using Raven.Client.Documents.Operations.Indexes;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.Documents.Operations.CdcSink.Schema;
using Raven.Client.Documents.Operations.CdcSink.Test;
using Raven.Client.Documents.Operations.QueueSink;
using Raven.Client.Documents.Operations.Refresh;
using Raven.Client.Documents.Operations.Replication;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Client.Documents.Operations.TimeSeries;
using Raven.Client.Documents.Operations.TransactionsRecording;
using Raven.Client.Documents.Queries;
using Raven.Client.Documents.Queries.Sorting;
using Raven.Client.Documents.Queries.Timings;
using Raven.Client.Documents.Session;
using Raven.Client.Documents.Session.Operations;
using Raven.Client.Documents.Smuggler;
using Raven.Client.Documents.Subscriptions;
using Raven.Client.Exceptions.Commercial;
using Raven.Client.Http;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Client.ServerWide.Operations.Certificates;
using Raven.Client.ServerWide.Operations.Configuration;
using Raven.Client.ServerWide.Operations.Integrations.PostgreSQL;
using Raven.Client.ServerWide.Operations.Logs;
using Raven.Client.ServerWide.Operations.Migration;
using Raven.Client.ServerWide.Operations.OngoingTasks;
using Raven.Client.ServerWide.Operations.TrafficWatch;
using Raven.Client.ServerWide.Sharding;
using Raven.Client.Util;
using Raven.Server.Commercial;
using Raven.Server.Config;
using Raven.Server.Dashboard;
using Raven.Server.Dashboard.Cluster;
using Raven.Server.Dashboard.Cluster.Notifications;
using Raven.Server.Dashboard.Cluster.Notifications.DatabaseNotifications;
using Raven.Server.Documents;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.Commands.Replication;
using Raven.Server.Documents.ETL;
using Raven.Server.Documents.ETL.Providers.AI.Embeddings.Stats;
using Raven.Server.Documents.ETL.Providers.AI.Embeddings.Test;
using Raven.Server.Documents.ETL.Providers.AI.GenAi.Stats;
using Raven.Server.Documents.ETL.Providers.AI.GenAi.Test;
using Raven.Server.Documents.ETL.Providers.ElasticSearch.Test;
using Raven.Server.Documents.ETL.Providers.OLAP;
using Raven.Server.Documents.ETL.Providers.OLAP.Test;
using Raven.Server.Documents.ETL.Providers.Queue.Test;
using Raven.Server.Documents.ETL.Providers.RelationalDatabase.Common;
using Raven.Server.Documents.ETL.Providers.RelationalDatabase.Common.Test;
using Raven.Server.Documents.ETL.Stats;
using Raven.Server.Documents.TasksErrors;
using Raven.Server.Documents.Handlers;
using Raven.Server.Documents.Handlers.Admin;
using Raven.Server.Documents.Handlers.AI.Agents;
using Raven.Server.Documents.Handlers.Batches;
using Raven.Server.Documents.Handlers.Debugging;
using Raven.Server.Documents.Handlers.Processors.Indexes;
using Raven.Server.Documents.Indexes.Debugging;
using Raven.Server.Documents.Indexes.IndexMerging;
using Raven.Server.Documents.Indexes.Spatial;
using Raven.Server.Documents.Indexes.Test;
using Raven.Server.Documents.Patch;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.Restore;
using Raven.Server.Documents.Queries;
using Raven.Server.Documents.Queries.Dynamic;
using Raven.Server.Documents.QueueSink.Stats.Performance;
using Raven.Server.Documents.CdcSink;
using Raven.Server.Documents.QueueSink.Test;
using Raven.Server.Documents.Replication;
using Raven.Server.Documents.Replication.Stats;
using Raven.Server.Documents.Revisions;
using Raven.Server.Documents.Sharding.Handlers;
using Raven.Server.Documents.Studio;
using Raven.Server.Documents.Subscriptions;
using Raven.Server.Documents.TcpHandlers;
using Raven.Server.EventListener;
using Raven.Server.Integrations.PostgreSQL.Handlers;
using Raven.Server.NotificationCenter;
using Raven.Server.NotificationCenter.Notifications;
using Raven.Server.NotificationCenter.Notifications.Details;
using Raven.Server.NotificationCenter.Notifications.Server;
using Raven.Server.Rachis;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.BackgroundTasks;
using Raven.Server.ServerWide.Maintenance;
using Raven.Server.ServerWide.Sharding;
using Raven.Server.Smuggler.Documents;
using Raven.Server.Smuggler.Documents.Data;
using Raven.Server.Smuggler.Migration;
using Raven.Server.SqlMigration;
using Raven.Server.SqlMigration.Model;
using Raven.Server.SqlMigration.Schema;
using Raven.Server.Utils;
using Raven.Server.Utils.IoMetrics;
using Raven.Server.Web.Authentication;
using Raven.Server.Web.Studio;
using Raven.Server.Web.Studio.Processors;
using Raven.Server.Web.System;
using Raven.Server.Web.System.Processors.CompareExchange;
using Raven.Server.Web.System.Processors.Studio;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Logging;
using Sparrow.Server.Meters;
using TypeScripter;
using TypeScripter.TypeScript;
using Voron.Data.BTrees;
using Voron.Debugging;
using static Raven.Server.Web.Studio.StudioTasksHandler;
using LicenseConfiguration = Raven.Server.Config.Categories.LicenseConfiguration;
using Operation = Raven.Server.Documents.Operations.Operation;
using PatchRequest = Raven.Server.Documents.Patch.PatchRequest;
using Size = Sparrow.Size;
using Raven.Server.Documents.CdcSink.Stats.Performance;
using Raven.Server.Documents.CdcSink.Handlers;

namespace TypingsGenerator
{
    public class Program
    {
        public static readonly string TargetDirectory = "src/Raven.Studio/";
        public const string TypingsDirectory = "typings/server";

        public static void Main(string[] args)
        {
            string studioDir = FindStudioDirectory();

            string targetDir = Path.Combine(studioDir, TypingsDirectory);

            Console.WriteLine("Using directory: " + Path.GetFullPath(targetDir));
            Directory.CreateDirectory(targetDir);

            var scripter = new CustomScripter()
                .UsingFormatter(new CustomFormatter
                {
                    EnumsAsString = true
                });

            scripter
                .WithTypeMapping(TsPrimitive.String, typeof(Char))
                .WithTypeMapping(TsPrimitive.String, typeof(Guid))
                .WithTypeMapping(TsPrimitive.String, typeof(TimeSpan))
                .WithTypeMapping(TsPrimitive.Number, typeof(Size))
                .WithTypeMapping(TsPrimitive.Number, typeof(UInt32))
                .WithTypeMapping(TsPrimitive.Number, typeof(UInt64))
                .WithTypeMapping(new TsInterface(new TsName("Array")), typeof(HashSet<>))
                .WithTypeMapping(new TsInterface(new TsName("Array")), typeof(List<>))
                .WithTypeMapping(new TsInterface(new TsName("Array")), typeof(LinkedList<>))
                .WithTypeMapping(new TsInterface(new TsName("Array")), typeof(IEnumerable<>))
                .WithTypeMapping(new TsInterface(new TsName("Array")), typeof(Queue<>))
                .WithTypeMapping(new TsInterface(new TsName("Array")), typeof(ConcurrentQueue<>))
                .WithTypeMapping(new TsInterface(new TsName("Array")), typeof(IReadOnlyList<>))
                .WithTypeMapping(new TsInterface(new TsName("Array")), typeof(IReadOnlyCollection<>))
                .WithTypeMapping(new TsInterface(new TsName("Array")), typeof(SortedSet<>))
                .WithTypeMapping(new TsInterface(new TsName("Record<Raven.Server.Commercial.ConfigurationStepType, Raven.Server.Commercial.SetupActionInfo>")),
                    typeof(IDictionary<ConfigurationStepType, SetupActionInfo>))
                .WithTypeMapping(new TsInterface(new TsName("Array")), typeof(ISet<>))
                .WithTypeMapping(new TsInterface(new TsName("dictionary<Raven.Client.Documents.Queries.Timings.QueryTimings>")),
                    typeof(IDictionary<string, QueryTimings>))
                .WithTypeMapping(new TsInterface(new TsName("dictionary<Raven.Server.NotificationCenter.Notifications.Details.HugeDocumentInfo>")),
                    typeof(ConcurrentDictionary<string, HugeDocumentInfo>))
                .WithTypeMapping(TsPrimitive.Any, typeof(TreePage))
                .WithTypeMapping(TsPrimitive.String, typeof(DateTime))
                .WithTypeMapping(TsPrimitive.String, typeof(LazyStringValue))
                .WithTypeMapping(TsPrimitive.Any, typeof(DynamicJsonValue))
                .WithTypeMapping(TsPrimitive.Any, typeof(IDynamicJson))
                .WithTypeMapping(new TsArray(TsPrimitive.Any, 1), typeof(BlittableJsonReaderArray))
                .WithTypeMapping(new TsArray(TsPrimitive.Any, 1), typeof(DynamicJsonArray))
                .WithTypeMapping(new TsArray(TsPrimitive.Any, 1), typeof(IEnumerable))
                .WithTypeMapping(new TsArray(TsPrimitive.Any, 1), typeof(IList))
                .WithTypeMapping(new TsArray(TsPrimitive.Any, 1), typeof(ConversationDocument.MessagesList))
                .WithTypeMapping(TsPrimitive.Any, typeof(TaskCompletionSource<object>))
                .WithTypeMapping(TsPrimitive.Any, typeof(BlittableJsonReaderObject));

            scripter = ConfigureTypes(scripter);
            Directory.Delete(targetDir, true);
            Directory.CreateDirectory(targetDir);
            scripter
                .SaveToDirectory(targetDir);

            var endpoints = new EndpointsExporter();
            endpoints.Create(targetDir);

            var configuration = new ConfigurationExporter();
            configuration.Create(targetDir);

            var icons = new IconsExporter();
            icons.Create(studioDir, targetDir);
        }

        private static Scripter ConfigureTypes(Scripter scripter)
        {
            var ignoredTypes = new HashSet<Type>
            {
                typeof(IEquatable<>),
                typeof(IComparable<>),
                typeof(IComparable),
                typeof(IConvertible),
                typeof(IDisposable),
                typeof(IFormattable),
                typeof(Exception),
                typeof(IOperationProgress),
                typeof(IOperationResult)
            };

            scripter.UsingTypeFilter(type => ignoredTypes.Contains(type) == false);
            scripter.UsingTypeReader(new TypeReaderWithIgnoreMethods());

            scripter.AddType(typeof(ServerStatistics));
            scripter.AddType(typeof(CollectionStatistics));
            scripter.AddType(typeof(BatchRequestParser.CommandData));
            scripter.AddType(typeof(TransactionMode));

            scripter.AddType(typeof(ICommandData));

            // name validation
            scripter.AddType(typeof(StudioTasksHandler.ItemType));
            scripter.AddType(typeof(NameValidation));

            // database
            scripter.AddType(typeof(DatabasePutResult));
            scripter.AddType(typeof(AddDatabaseShardResult));
            scripter.AddType(typeof(DatabaseRecord));
            scripter.AddType(typeof(StudioDatabasesHandlerForGetDatabases.StudioDatabaseInfo));
            scripter.AddType(typeof(StudioDatabasesHandlerForGetDatabasesState.StudioDatabasesState));

            scripter.AddType(typeof(DatabaseStatistics));
            scripter.AddType(typeof(DetailedDatabaseStatistics));
            scripter.AddType(typeof(EssentialDatabaseStatistics));


            // database settings
            scripter.AddType(typeof(SettingsResult));
            scripter.AddType(typeof(ConfigurationEntryServerValue));
            scripter.AddType(typeof(ConfigurationEntryDatabaseValue));

            // restore database from cloud backup
            scripter.AddType(typeof(S3Settings));

            // footer
            scripter.AddType(typeof(FooterStatistics));
            scripter.AddType(typeof(IndexDefinition));
            scripter.AddType(typeof(PutIndexResult));
            scripter.AddType(typeof(IndexQuery));
            scripter.AddType(typeof(QueryTimings));
            scripter.AddType(typeof(QueryInspectionNode));
            scripter.AddType(typeof(DynamicQueryToIndexMatcher.Explanation));

            // attachments
            scripter.AddType(typeof(AttachmentName));
            scripter.AddType(typeof(AttachmentDetails));

            // notifications
            scripter.AddType(typeof(AlertRaised));
            scripter.AddType(typeof(NotificationUpdated));
            scripter.AddType(typeof(OperationChanged));
            scripter.AddType(typeof(BulkOperationResult.OperationDetails));
            scripter.AddType(typeof(DatabaseChanged));
            scripter.AddType(typeof(ClusterTopologyChanged));
            scripter.AddType(typeof(DatabaseStatsChanged));
            scripter.AddType(typeof(PerformanceHint));
            scripter.AddType(typeof(PagingPerformanceDetails));
            scripter.AddType(typeof(HugeDocumentsDetails));
            scripter.AddType(typeof(HugeDocumentInfo));
            scripter.AddType(typeof(MismatchedReferencesLoadWarning));
            scripter.AddType(typeof(ComplexFieldsWarning));
            scripter.AddType(typeof(BlockingTombstoneDetails));
            scripter.AddType(typeof(RequestLatencyDetail));
            scripter.AddType(typeof(WarnIndexOutputsPerDocument));
            scripter.AddType(typeof(IndexingReferenceLoadWarning));
            scripter.AddType(typeof(QueueSinkErrorsDetails));
            scripter.AddType(typeof(CpuCreditsExhaustionWarning));
            scripter.AddType(typeof(ConflictPerformanceDetails));
            scripter.AddType(typeof(AdoptOrphanedRevisionsResult));
            scripter.AddType(typeof(ExceededTokenThresholdDetails));

            // subscriptions
            scripter.AddType(typeof(SubscriptionStatsCollector));
            scripter.AddType(typeof(SubscriptionWorkerOptions));
            scripter.AddType(typeof(SubscriptionError));
            scripter.AddType(typeof(SubscriptionTryout));

            // changes
            scripter.AddType(typeof(OperationStatusChange));
            scripter.AddType(typeof(DeterminateProgress));
            scripter.AddType(typeof(IndeterminateProgress));
            scripter.AddType(typeof(IndeterminateProgressCount));
            scripter.AddType(typeof(BulkOperationResult));
            scripter.AddType(typeof(ReplayTxOperationResult));
            scripter.AddType(typeof(BulkInsertProgress));
            scripter.AddType(typeof(OperationExceptionResult));
            scripter.AddType(typeof(DocumentChange));
            scripter.AddType(typeof(IndexChange));
            scripter.AddType(typeof(Operation));
            scripter.AddType(typeof(NewVersionAvailableDetails));
            scripter.AddType(typeof(MessageDetails));
            scripter.AddType(typeof(ExceptionDetails));
            scripter.AddType(typeof(EtlTaskHealthChangeDetails));

            // alerts
            scripter.AddType(typeof(EtlWarningDetails));
            scripter.AddType(typeof(SlowSqlDetails));
            scripter.AddType(typeof(SlowIoDetails));
            scripter.AddType(typeof(ServerLimitsDetails));

            // indexes
            scripter.AddType(typeof(IndexDefinition));
            scripter.AddType(typeof(PutIndexResult));
            scripter.AddType(typeof(IndexStats));
            scripter.AddType(typeof(IndexMergeResults));
            scripter.AddType(typeof(IndexingStatus));
            scripter.AddType(typeof(IndexPerformanceStats));
            scripter.AddType(typeof(IndexDefinition));
            scripter.AddType(typeof(TermsQueryResult));
            scripter.AddType(typeof(IndexProgress));
            scripter.AddType(typeof(IndexesProgress));
            scripter.AddType(typeof(IndexErrors));
            scripter.AddType(typeof(Raven.Server.Documents.Indexes.IndexMerging.SourceCodeBeautifier.FormattedExpression));
            scripter.AddType(typeof(IndexTypeInfo));
            scripter.AddType(typeof(AdminIndexHandler.DumpIndexResult));
            scripter.AddType(typeof(IndexDefaults));
            scripter.AddType(typeof(IndexOptimizeResult));
            scripter.AddType(typeof(TestIndexParameters));
            scripter.AddType(typeof(TestIndexResult));
            scripter.AddType(typeof(IndexResetMode));
            scripter.AddType(typeof(ConversionOutputType));

            // cluster
            scripter.AddType(typeof(ClusterTopology));
            scripter.AddType(typeof(ClusterObserverDecisions));
            scripter.AddType(typeof(CandidateDebugView));
            scripter.AddType(typeof(FollowerDebugView));
            scripter.AddType(typeof(LeaderDebugView));
            scripter.AddType(typeof(PassiveDebugView));
            scripter.AddType(typeof(Raven.Client.ServerWide.Commands.NodeInfo));
            scripter.AddType(typeof(Raven.Server.Commercial.NodeInfo));
            scripter.AddType(typeof(SetupInfo));
            scripter.AddType(typeof(UnsecuredSetupInfo));

            // query
            scripter.AddType(typeof(QueryResult<,>));
            scripter.AddType(typeof(PutResult));

            // spatial query
            scripter.AddType(typeof(SpatialUnits));
            scripter.AddType(typeof(SpatialShapeType));
            scripter.AddType(typeof(SpatialShapeBase));
            scripter.AddType(typeof(Circle));
            scripter.AddType(typeof(Polygon));

            // patch
            scripter.AddType(typeof(PatchRequest));
            scripter.AddType(typeof(PatchResult));
            scripter.AddType(typeof(PatchDebugActions));

            scripter.AddType(typeof(RawShardingConfiguration));
            scripter.AddType(typeof(AddDatabaseShardResult));
            scripter.AddType(typeof(ReshardingHandler.ReshardingResult));

            // smuggler
            scripter.AddType(typeof(DatabaseSmugglerImportOptions));
            scripter.AddType(typeof(DatabaseSmugglerOptionsServerSide));
            scripter.AddType(typeof(SmugglerResult));
            scripter.AddType(typeof(ShardedSmugglerResult));
            scripter.AddType(typeof(ShardedSmugglerProgress));
            scripter.AddType(typeof(ShardedBackupResult));
            scripter.AddType(typeof(ShardedBackupProgress));
            scripter.AddType(typeof(SingleDatabaseMigrationConfiguration));
            scripter.AddType(typeof(OfflineMigrationResult));
            scripter.AddType(typeof(OfflineMigrationProgress));
            scripter.AddType(typeof(BuildInfoWithResourceNames));
            scripter.AddType(typeof(MigratedServerUrls));
            scripter.AddType(typeof(MigrationConfiguration));
            scripter.AddType(typeof(CsvImportOptions));

            // revisions
            scripter.AddType(typeof(RevisionsConfiguration));
            scripter.AddType(typeof(RevertRevisionsRequest));
            scripter.AddType(typeof(RevertResult));
            scripter.AddType(typeof(EnforceRevisionsConfigurationOperation.Parameters));
            scripter.AddType(typeof(EnforceConfigurationResult));
            scripter.AddType(typeof(GetRevisionsCountOperation.DocumentRevisionsCount));
            scripter.AddType(typeof(RevisionsStorage.RevisionType));

            // cluster dashboard
            scripter.AddType(typeof(WidgetRequest));
            scripter.AddType(typeof(WidgetMessage));
            scripter.AddType(typeof(CpuUsagePayload));
            scripter.AddType(typeof(GcInfoPayload));
            scripter.AddType(typeof(ServerTimePayload));
            scripter.AddType(typeof(MemoryUsagePayload));
            scripter.AddType(typeof(StorageUsagePayload));
            scripter.AddType(typeof(IoStatsPayload));
            scripter.AddType(typeof(DatabaseIndexingSpeedPayload));
            scripter.AddType(typeof(DatabaseStorageUsagePayload));
            scripter.AddType(typeof(IndexingSpeedPayload));
            scripter.AddType(typeof(TrafficWatchPayload));
            scripter.AddType(typeof(DatabaseTrafficWatchPayload));
            scripter.AddType(typeof(DatabaseOverviewPayload));
            scripter.AddType(typeof(OngoingTasksPayload));
            scripter.AddType(typeof(ClusterOverviewPayload));
            scripter.AddType(typeof(DatabaseNotificationsSummaryPayload));
            scripter.AddType(typeof(DatabaseNotificationsSummaryRequestConfig));

            // debug package analyzer (RavenDB-24115) - reuses the dashboard payloads above
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.DebugPackageAnalysisSummary));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.DebugPackageNodeAnalysisSummary));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Issues.DebugPackageAnalysisIssues));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Issues.DetectedIssue));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Issues.IssueSeverity));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Issues.IssueCategory));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Errors.DebugPackageAnalyzeErrors));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Errors.AnalyzeError));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Errors.AnalyzeErrorSeverity));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Results.CpuUsageAnalysisInfo));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Results.Memory.MemoryAnalysisInfo));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Results.Memory.ManagedMemoryAnalysisInfo));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Results.Memory.UnmanagedMemoryAnalysisInfo));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Results.NetworkAnalysisInfo));
            scripter.AddType(typeof(Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Results.TcpConnections));

            // data archival
            scripter.AddType(typeof(DataArchivalConfiguration));

            // expiration
            scripter.AddType(typeof(ExpirationConfiguration));

            // documents compression
            scripter.AddType(typeof(DocumentsCompressionConfiguration));

            // refresh
            scripter.AddType(typeof(RefreshConfiguration));

            // storage report
            scripter.AddType(typeof(StorageReport));
            scripter.AddType(typeof(DetailedStorageReport));

            // map reduce visualizer
            scripter.AddType(typeof(ReduceTree));

            // license
            scripter.AddType(typeof(License));
            scripter.AddType(typeof(UserRegistrationInfo));
            scripter.AddType(typeof(LicenseStatus));
            scripter.AddType(typeof(LicenseLimitWarning));
            scripter.AddType(typeof(LicenseSupportInfo));
            scripter.AddType(typeof(LicenseRenewalResult));
            scripter.AddType(typeof(LicenseConfiguration));
            scripter.AddType(typeof(LicenseHandler.ConnectivityToLicenseServer));
            scripter.AddType(typeof(LicenseLeaseResult));
            scripter.AddType(typeof(LicenseLimitsUsage));
            scripter.AddType(typeof(DatabaseLicenseLimitsUsage));

            // feedback form
            scripter.AddType(typeof(FeedbackForm));

            // io metrics stats
            scripter.AddType(typeof(IOMetricsHistoryStats));
            scripter.AddType(typeof(IOMetricsRecentStats));
            scripter.AddType(typeof(IOMetricsRecentStatsAdditionalTypes));
            scripter.AddType(typeof(IOMetricsFileStats));
            scripter.AddType(typeof(IOMetricsEnvironment));
            scripter.AddType(typeof(IOMetricsResponse));
            scripter.AddType(typeof(FileStatus));
            scripter.AddType(typeof(IoMetrics.MeterType));

            // replication stats
            scripter.AddType(typeof(LiveReplicationPerformanceCollector.OutgoingPerformanceStats));
            scripter.AddType(typeof(LiveReplicationPerformanceCollector.IncomingPerformanceStats));

            // conflicts
            scripter.AddType(typeof(GetConflictsResult));
            scripter.AddType(typeof(ConflictResolverAdvisor.MergeResult));
            scripter.AddType(typeof(ConflictSolver));

            // ongoing tasks - common
            scripter.AddType(typeof(OngoingTasksResult));
            scripter.AddType(typeof(OngoingTask));
            scripter.AddType(typeof(OngoingTaskType));
            scripter.AddType(typeof(OngoingTaskState));
            scripter.AddType(typeof(OngoingTaskConnectionStatus));
            scripter.AddType(typeof(NodeId));
            scripter.AddType(typeof(ModifyOngoingTaskResult));
            scripter.AddType(typeof(Transformation));
            scripter.AddType(typeof(SchemaType));
            scripter.AddType(typeof(TaskErrors));

            // ongoing tasks - replication
            scripter.AddType(typeof(OngoingTaskReplication));
            scripter.AddType(typeof(ExternalReplication));

            // ongoing tasks - pull replication
            scripter.AddType(typeof(PullReplicationDefinition));
            scripter.AddType(typeof(PullReplicationDefinitionAndCurrentConnections));
            scripter.AddType(typeof(PullReplicationAsSink));
            scripter.AddType(typeof(OngoingTaskPullReplicationAsSink));
            scripter.AddType(typeof(OngoingTaskPullReplicationAsHub));
            scripter.AddType(typeof(PullReplicationHandler.PullReplicationCertificate));
            scripter.AddType(typeof(ReplicationHubAccess));
            scripter.AddType(typeof(DetailedReplicationHubAccess));
            scripter.AddType(typeof(ReplicationHubAccessResult));

            // ongoing tasks - backup
            scripter.AddType(typeof(OngoingTaskBackup));
            scripter.AddType(typeof(PeriodicBackupConfiguration));
            scripter.AddType(typeof(PeriodicBackupConnectionType));
            scripter.AddType(typeof(RestoreBackupConfiguration));
            scripter.AddType(typeof(RestoreFromS3Configuration));
            scripter.AddType(typeof(RestoreFromAzureConfiguration));
            scripter.AddType(typeof(RestoreFromGoogleCloudConfiguration));
            scripter.AddType(typeof(RestoreType));
            scripter.AddType(typeof(RestorePoints));
            scripter.AddType(typeof(RestoreProgress));
            scripter.AddType(typeof(StudioTasksHandler.NextCronExpressionOccurrence));
            scripter.AddType(typeof(OfflineMigrationConfiguration));
            scripter.AddType(typeof(BackupProgress));
            scripter.AddType(typeof(StartBackupOperationResult));
            scripter.AddType(typeof(GetPeriodicBackupStatusOperationResult));
            scripter.AddType(typeof(Raven.Server.ServerWide.Backups.BackupDecisionLogDetails));
            scripter.AddType(typeof(Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistory));
            scripter.AddType(typeof(Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryTimeline));
            scripter.AddType(typeof(Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupActivitySortBy));
            scripter.AddType(typeof(Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupHistoryGroupBy));
            scripter.AddType(typeof(Raven.Server.Documents.PeriodicBackup.BackupHistory.BackupRunType));
            scripter.AddType(typeof(Raven.Server.ServerWide.Backups.Upcoming.UpcomingBackups));
            scripter.AddType(typeof(Raven.Server.ServerWide.Backups.Upcoming.UpcomingBackupsTimeline));
            scripter.AddType(typeof(Raven.Server.ServerWide.Backups.Upcoming.UpcomingBackupStatus));

            // ongoing tasks - subscription
            scripter.AddType(typeof(OngoingTaskSubscription));
            scripter.AddType(typeof(SubscriptionTryout));
            scripter.AddType(typeof(DocumentWithException));
            scripter.AddType(typeof(SubscriptionStateWithNodeDetails));
            scripter.AddType(typeof(SubscriptionConnectionsDetails));
            scripter.AddType(typeof(ChangeVectorEntry));
            scripter.AddType(typeof(SubscriptionCreationOptions));
            scripter.AddType(typeof(Constants.Documents.SubscriptionChangeVectorSpecialStates));
            scripter.AddType(typeof(SubscriptionOpeningStrategy));
            scripter.AddType(typeof(SubscriptionTaskPerformanceStats));

            // ongoing tasks - non-etl progress
            scripter.AddType(typeof(GetReplicationOngoingTasksProgressCommand.ReplicationTaskProgressResponse));
            scripter.AddType(typeof(GetOutgoingInternalReplicationProgressCommand.InternalReplicationTaskProgressResponse));
            scripter.AddType(typeof(InternalReplicationTaskProgress));

            // ongoing tasks - ravenDB ETL
            scripter.AddType(typeof(EtlTaskProgress));
            scripter.AddType(typeof(OngoingTaskRavenEtl));
            scripter.AddType(typeof(RavenEtlConfiguration));
            scripter.AddType(typeof(EtlProcessStatistics));
            scripter.AddType(typeof(EtlType));
            scripter.AddType(typeof(EtlTaskPerformanceStats));

            // ongoing tasks - Queue Sink

            scripter.AddType(typeof(QueueSinkTaskPerformanceStats));
            scripter.AddType(typeof(QueueSinkPerformanceOperation));

            // ongoing tasks - SQL ETL
            scripter.AddType(typeof(OngoingTaskSqlEtl));
            scripter.AddType(typeof(SqlEtlConfiguration));
            scripter.AddType(typeof(TestRelationalDatabaseEtlScript<SqlConnectionString, SqlEtlConfiguration>));
            scripter.AddType(typeof(SqlEtlTable));
            scripter.AddType(typeof(RelationalDatabaseEtlTestScriptResult));

            // ongoing tasks - Olap ETL
            scripter.AddType(typeof(OngoingTaskOlapEtl));
            scripter.AddType(typeof(OlapEtlConfiguration));
            scripter.AddType(typeof(OlapEtlTable));
            scripter.AddType(typeof(EtlPerformanceOperation));
            scripter.AddType(typeof(OlapEtlPerformanceOperation));
            scripter.AddType(typeof(OlapEtlTestScriptResult));
            scripter.AddType(typeof(TestOlapEtlScript));

            // ongoing tasks - Elastic Search ETL
            scripter.AddType(typeof(OngoingTaskElasticSearchEtl));
            scripter.AddType(typeof(ElasticSearchEtlConfiguration));
            scripter.AddType(typeof(ElasticSearchEtlTestScriptResult));
            scripter.AddType(typeof(TestElasticSearchEtlScript));

            // ongoing tasks - Queue ETL
            scripter.AddType(typeof(OngoingTaskQueueEtl));
            scripter.AddType(typeof(OngoingTaskQueueSink));
            scripter.AddType(typeof(QueueEtlConfiguration));
            scripter.AddType(typeof(QueueSinkConfiguration));
            scripter.AddType(typeof(QueueEtlTestScriptResult));
            scripter.AddType(typeof(TestQueueEtlScript));
            scripter.AddType(typeof(KafkaConnectionSettings));
            scripter.AddType(typeof(TestQueueSinkScript));
            scripter.AddType(typeof(TestQueueSinkScriptResult));

            // ongoing tasks - CDC Sink
            scripter.AddType(typeof(OngoingTaskCdcSink));
            scripter.AddType(typeof(TestCdcSinkMappingRequest));
            scripter.AddType(typeof(TestCdcSinkMappingResult));
            scripter.AddType(typeof(CdcSinkSchemaRequest));
            scripter.AddType(typeof(CdcSinkSourceSchema));
            scripter.AddType(typeof(CdcSinkPerformanceStats));
            scripter.AddType(typeof(CdcSinkProcessPerformanceStats));
            scripter.AddType(typeof(CdcSinkTaskPerformanceStats));
            scripter.AddType(typeof(CdcTestRequest));
            scripter.AddType(typeof(CdcTestResult));

            // ongoing tasks - Snowflake ETL
            scripter.AddType(typeof(OngoingTaskSnowflakeEtl));
            scripter.AddType(typeof(SnowflakeEtlConfiguration));
            scripter.AddType(typeof(TestRelationalDatabaseEtlScript<SnowflakeConnectionString, SnowflakeEtlConfiguration>));
            scripter.AddType(typeof(SnowflakeEtlTable));

            // ongoing tasks - Embeddings Generation
            scripter.AddType(typeof(EmbeddingsGeneration));
            scripter.AddType(typeof(EmbeddingsGenerationConfiguration));
            scripter.AddType(typeof(TestEmbeddingsGenerationScript));
            scripter.AddType(typeof(EmbeddingsGenerationTestScriptResult));
            scripter.AddType(typeof(AiConnectorType));
            scripter.AddType(typeof(EmbeddingsGenerationPerformanceOperation));

            // ongoing tasks - GenAI
            scripter.AddType(typeof(GenAiConfiguration));
            scripter.AddType(typeof(GenAi));
            scripter.AddType(typeof(TestGenAiScript));
            scripter.AddType(typeof(GenAiTestScriptResult));
            scripter.AddType(typeof(GenAiPerformanceOperation));

            // AI
            scripter.AddType(typeof(AiModelsRequest));
            scripter.AddType(typeof(ConversationDocument));

            // AI Agent
            scripter.AddType(typeof(AiAgentConfiguration));
            scripter.AddType(typeof(RequestBody));
            scripter.AddType(typeof(AiAgentProcessorForTestConversation.AiAgentTestRequest));
            scripter.AddType(typeof(AiAgentProcessorForTestConversation.AiAgentTestResult));
            scripter.AddType(typeof(AiAgentActionRequest));
            scripter.AddType(typeof(ConversionRequestBody));
            scripter.AddType(typeof(AiOutputOptions));

            // ongoing tasks - ETLs
            scripter.AddType(typeof(EtlTaskStats));
            scripter.AddType(typeof(EtlProcessTransformationStats));

            // connection strings
            scripter.AddType(typeof(ConnectionString));
            scripter.AddType(typeof(RavenConnectionString));
            scripter.AddType(typeof(SqlConnectionString));
            scripter.AddType(typeof(ElasticSearchConnectionString));
            scripter.AddType(typeof(QueueConnectionString));
            scripter.AddType(typeof(ConnectionStringType));
            scripter.AddType(typeof(GetConnectionStringsResult));
            scripter.AddType(typeof(AiConnectionString));

            // server-wide tasks
            scripter.AddType(typeof(AdminStudioServerWideHandler.ServerWideTasksResult));
            scripter.AddType(typeof(AdminStudioServerWideHandler.ServerWideTasksResult.ServerWideBackupTask));
            scripter.AddType(typeof(AdminStudioServerWideHandler.ServerWideTasksResult.ServerWideExternalReplicationTask));
            scripter.AddType(typeof(ServerWideBackupConfiguration));
            scripter.AddType(typeof(ServerWideExternalReplication));
            scripter.AddType(typeof(PutServerWideBackupConfigurationResponse));
            scripter.AddType(typeof(ServerWideExternalReplicationResponse));
            scripter.AddType(typeof(ServerWideTasksResult<>));

            // certificates
            scripter.AddType(typeof(CertificateDefinition));

            // admin logs
            scripter.AddType(typeof(LogLevel));
            scripter.AddType(typeof(SetLogsConfigurationOperation.Parameters));
            scripter.AddType(typeof(GetLogsConfigurationResult));
            scripter.AddType(typeof(PutTrafficWatchConfigurationOperation.Parameters));
            scripter.AddType(typeof(EventListenerToLog.EventListenerConfiguration));

            // adminJs console
            scripter.AddType(typeof(AdminJsScript));

            scripter.AddType(typeof(TrafficWatchHttpChange));
            scripter.AddType(typeof(TrafficWatchTcpChange));

            scripter.AddType(typeof(NodeConnectionTestResult));
            scripter.AddType(typeof(AiConnectionTestResult));
            scripter.AddType(typeof(ClientCertificateGenerationResult));

            // request with POST parameters
            scripter.AddType(typeof(DeleteDatabasesOperation.Parameters));
            scripter.AddType(typeof(ToggleDatabasesStateOperation.Parameters));
            scripter.AddType(typeof(SetDatabasesLockOperation.Parameters));
            scripter.AddType(typeof(SetIndexesLockOperation.Parameters));
            scripter.AddType(typeof(SetIndexesPriorityOperation.Parameters));
            scripter.AddType(typeof(DeleteRevisionsOperation.Parameters));
            scripter.AddType(typeof(ReorderDatabaseMembersOperation.Parameters));

            scripter.AddType(typeof(LicenseLimitException));

            scripter.AddType(typeof(CompactSettings));
            scripter.AddType(typeof(CompactionResult));
            scripter.AddType(typeof(CompactionProgress));

            // server setup
            scripter.AddType(typeof(UnsecuredSetupInfo));
            scripter.AddType(typeof(SetupInfo));
            scripter.AddType(typeof(ContinueSetupInfo));
            scripter.AddType(typeof(ClaimDomainInfo));
            scripter.AddType(typeof(SetupProgressAndResult));
            scripter.AddType(typeof(UserDomainsAndLicenseInfo));
            scripter.AddType(typeof(UserDomainsWithIps));
            scripter.AddType(typeof(SetupMode));
            scripter.AddType(typeof(ConfigurationNodeInfo));
            scripter.AddType(typeof(SetupParameters));
            scripter.AddType(typeof(ConfigurationStepType));
            scripter.AddType(typeof(SetupActionInfo));

            // compare exchange
            scripter.AddType(typeof(CompareExchangeHandlerProcessorForGetCompareExchangeValues.CompareExchangeListItem));
            scripter.AddType(typeof(CompareExchangeResult<object>));
            scripter.AddType(typeof(CompareExchangeValue<object>));

            // debug
            scripter.AddType(typeof(ServerWideDebugInfoPackageHandler.DebugInfoPackageContentType));
            scripter.AddType(typeof(ThreadsInfo));
            scripter.AddType(typeof(MemoryDebugHandler.MemoryInfo));
            scripter.AddType(typeof(TombstoneCleaner.TombstonesState));
            scripter.AddType(typeof(BucketsResults));
            scripter.AddType(typeof(BucketInfo));

            // counters
            scripter.AddType(typeof(CounterBatch));
            scripter.AddType(typeof(CountersDetail));
            scripter.AddType(typeof(CounterDetail));
            scripter.AddType(typeof(CounterOperationType));

            // sql migration
            scripter.AddType(typeof(DatabaseSchema));
            scripter.AddType(typeof(MigrationProvider));
            scripter.AddType(typeof(MigrationRequest));
            scripter.AddType(typeof(MigrationResult));
            scripter.AddType(typeof(MigrationProgress));
            scripter.AddType(typeof(MigrationTestRequest));

            // document size details
            scripter.AddType(typeof(DocumentSizeDetails));

            // version info
            scripter.AddType(typeof(LatestVersionCheck.VersionInfo));

            // two-factor
            scripter.AddType(typeof(TwoFactorAuthenticationHandler.TotpServerConfiguration));

            // time series
            scripter.AddType(typeof(TimeSeriesStatistics));
            scripter.AddType(typeof(TimeSeriesDetails));
            scripter.AddType(typeof(TimeSeriesOperation));
            scripter.AddType(typeof(TimeSeriesOperation.AppendOperation));
            scripter.AddType(typeof(TimeSeriesOperation.DeleteOperation));
            scripter.AddType(typeof(TimeSeriesOperation.IncrementOperation));
            scripter.AddType(typeof(TimeSeriesConfiguration));

            // studio configuration
            scripter.AddType(typeof(ServerWideStudioConfiguration));
            scripter.AddType(typeof(StudioConfiguration));

            scripter.AddType(typeof(StudioTasksHandler.StudioBootstrapConfiguration));
            scripter.AddType(typeof(UpgradeInfoHandler.UpgradeInfoResponse));

            // custom sorters & analyzers
            scripter.AddType(typeof(SorterDefinition));
            scripter.AddType(typeof(AnalyzerDefinition));

            // integrations
            scripter.AddType(typeof(PostgreSqlUser));
            scripter.AddType(typeof(PostgreSqlUsernames));
            scripter.AddType(typeof(PostgreSqlServerStatus));

            scripter.AddType(typeof(StudioTasksHandler.OfflineMigrationValidation));

            scripter.AddType(typeof(StartTransactionsRecordingOperation.Parameters));
            scripter.AddType(typeof(TransactionsRecordingHandler.RecordingDetails));

            scripter.AddType(typeof(FolderPathOptions));
            scripter.AddType(typeof(DataDirectoryResult));

            scripter.AddType(typeof(LiveRunningQueriesCollector.ExecutingQueryCollection));

            return scripter;
        }

        private static string FindStudioDirectory()
        {
            for (int i = 1; i < 10; i++)
            {
                var dir = string.Concat(Enumerable.Repeat("../", i)) + TargetDirectory;
                var fullPath = Path.GetFullPath(dir);
                if (Directory.Exists(fullPath))
                    return fullPath;
            }

            throw new FileNotFoundException("Unable to find Studio directory");
        }
    }
}

using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.Linq;
using System.Reflection;
using Corax.Querying.Planning;
using Corax.Utils;
using Microsoft.Extensions.Configuration;
using Raven.Client;
using Raven.Client.Documents.DataArchival;
using Raven.Client.Documents.Indexes;
using Raven.Server.Commercial;
using Raven.Server.Config.Attributes;
using Raven.Server.Config.Settings;
using Raven.Server.Documents.Indexes.Analysis;
using Raven.Server.Documents.Indexes.Configuration;
using Raven.Server.Documents.Indexes.Persistence.Lucene;
using Raven.Server.ServerWide;
using Raven.Server.Utils;
using Raven.Server.Utils.Features;
using Sparrow;
using Sparrow.Platform;
using Sparrow.Server.LowMemory;

namespace Raven.Server.Config.Categories
{
    [ConfigurationCategory(ConfigurationCategoryType.Indexing)]
    public class IndexingConfiguration : ConfigurationCategory
    {
        public const string SharedJournalsStorageName = "@SharedJournals";
        private bool? _runInMemory;

        private readonly RavenConfiguration _root;

        public static readonly Lazy<HashSet<string>> ValidIndexingConfigurationKeys = new Lazy<HashSet<string>>(GetValidIndexingConfigurationKeys);

        public IndexingConfiguration(RavenConfiguration root)
        {
            _root = root;

            SearchEngineType engineType;
            switch (root.LicenseType)
            {
                case LicenseType.None:
                case LicenseType.Community:
                case LicenseType.Developer:
                    engineType = SearchEngineType.Corax;
                    break;

                default:
                    engineType = SearchEngineType.Lucene;
                    break;
            }

            AutoIndexingEngineType = engineType;
            StaticIndexingEngineType = engineType;

            QueryClauseCacheDisabled = root.Core.FeaturesAvailability != FeaturesAvailability.Experimental;
            QueryClauseCacheSize = PlatformDetails.Is32Bits ? new Size(32, SizeUnit.Megabytes) : (MemoryInformation.TotalPhysicalMemory / 10);
            MaximumSizePerSegment = new Size(PlatformDetails.Is32Bits ? 128 : 1024, SizeUnit.Megabytes);
            LargeSegmentSizeToMerge = new Size(PlatformDetails.Is32Bits ? 16 : 32, SizeUnit.Megabytes);
            
            UnmanagedAllocationsBatchLimit = PlatformDetails.Is32Bits || _root.Storage.ForceUsing32BitsPager
                ? new Size(128, SizeUnit.Megabytes) 
                : new Size(2048, SizeUnit.Megabytes);

            var totalMem = MemoryInformation.TotalPhysicalMemory;

            Size defaultEncryptedTransactionSizeLimit;
            Size defaultMaxAllocationsAtDictionaryTraining;
            if (PlatformDetails.Is32Bits || _root.Storage.ForceUsing32BitsPager || totalMem <= new Size(1, SizeUnit.Gigabytes))
            {
                defaultEncryptedTransactionSizeLimit = new Size(96, SizeUnit.Megabytes);
                defaultMaxAllocationsAtDictionaryTraining = new Size(128, SizeUnit.Megabytes);
            }
            else if (totalMem <= new Size(4, SizeUnit.Gigabytes))
            {
                defaultEncryptedTransactionSizeLimit = new Size(128, SizeUnit.Megabytes);
                defaultMaxAllocationsAtDictionaryTraining = new Size(256, SizeUnit.Megabytes);
            }
            else if (totalMem <= new Size(16, SizeUnit.Gigabytes))
            {
                defaultEncryptedTransactionSizeLimit = new Size(256, SizeUnit.Megabytes);
                defaultMaxAllocationsAtDictionaryTraining = new Size(512, SizeUnit.Megabytes);
            }
            else if (totalMem <= new Size(64, SizeUnit.Gigabytes))
            {
                defaultEncryptedTransactionSizeLimit = new Size(512, SizeUnit.Megabytes);
                defaultMaxAllocationsAtDictionaryTraining = new Size(1024, SizeUnit.Megabytes);
            }
            else
            {
                defaultEncryptedTransactionSizeLimit = new Size(1024, SizeUnit.Megabytes);
                defaultMaxAllocationsAtDictionaryTraining = new Size(2048, SizeUnit.Megabytes);
            }
            
            EncryptedTransactionSizeLimit = defaultEncryptedTransactionSizeLimit;
            MaxAllocationsAtDictionaryTraining = defaultMaxAllocationsAtDictionaryTraining;

            MaxFacetQueryFilterSize = Size.Max(new Size(512, SizeUnit.Megabytes), totalMem / 10);

            MaxNumberOfThreadsForLocalEmbeddingsGeneration = Environment.ProcessorCount switch
            {
                <= 2 => 1,
                <= 8 => 2,
                <= 16 => 4,
                _ => 6
            };
        }
        
        private static HashSet<string> GetValidIndexingConfigurationKeys()
        {
            return RavenConfiguration.AllConfigurationEntriesForConfigurationNamesAndDebug.Value.Where(configurationEntry => configurationEntry.Category == ConfigurationCategoryType.Indexing.GetDescription()).SelectMany(configurationEntry => configurationEntry.Keys).ToHashSet();
        }

        [DefaultValue(false)]
        [Description("Set whether the indexes should run purely in memory. When running in memory, nothing is written to disk and if the server is restarted all data will be lost. This is mostly useful for testing.")]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.RunInMemory", ConfigurationEntryScope.ServerWideOrPerDatabase, setDefaultValueIfNeeded: false)]
        public virtual bool RunInMemory
        {
            get
            {
                if (_runInMemory == null)
                    _runInMemory = _root.Core.RunInMemory;

                return _runInMemory.Value;
            }

            protected set => _runInMemory = value;
        }

        [Description("Set whether to disable all indexes in the database")]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.Disable", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public virtual bool Disabled { get; protected set; }

        [Description("The default deployment mode for static indexes")]
        [DefaultValue(IndexDeploymentMode.Parallel)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Static.DeploymentMode", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public IndexDeploymentMode StaticIndexDeploymentMode { get; protected set; }

        [Description("The default deployment mode for auto indexes")]
        [DefaultValue(IndexDeploymentMode.Parallel)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Auto.DeploymentMode", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public IndexDeploymentMode AutoIndexDeploymentMode { get; protected set; }

        [Description("The default processing behavior for archived documents in auto indexes.")]
        [DefaultValue(ArchivedDataProcessingBehavior.ExcludeArchived)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.Auto.ArchivedDataProcessingBehavior", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public ArchivedDataProcessingBehavior AutoIndexArchivedDataProcessingBehavior{ get; protected set; }
        
        [Description("The default processing behavior for archived documents in static indexes that use Documents as their data source." +
                     "This setting does not apply to indexes based on Time Series or Counters, which default to IncludeArchived.")]
        [DefaultValue(ArchivedDataProcessingBehavior.ExcludeArchived)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.Static.ArchivedDataProcessingBehavior", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public ArchivedDataProcessingBehavior StaticIndexArchivedDataProcessingBehavior{ get; protected set; }

        [Description("Indicate if indexing performance metrics are gathered")]
        [DefaultValue(true)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Metrics.Enabled", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public virtual bool EnableMetrics { get; protected set; }

        [ReadOnlyPath]
        public virtual PathSetting StoragePath => field ??= _root.ResourceType == ResourceType.Server ? null : _root.Core.DataDirectory.Combine("Indexes");

        [ReadOnlyPath]
        public virtual PathSetting SharedJournalsPath => field ??= _root.ResourceType == ResourceType.Server ? null : _root.Core.DataDirectory.Combine("Indexes").Combine(SharedJournalsStorageName);
        
        [Description("Use this setting to specify a different path for the indexes' temporary files. By default, temporary files are created under the Temp folder inside the index data directory.")]
        [DefaultValue(null)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.TempPath", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public virtual PathSetting TempPath { get; protected set; }

        [Description("How long indexing will keep document transaction open when indexing. After this the transaction will be reopened.")]
        [DefaultValue(15)]
        [TimeUnit(TimeUnit.Seconds)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.MaxTimeForDocumentTransactionToRemainOpenInSec", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public TimeSetting MaxTimeForDocumentTransactionToRemainOpen { get; protected set; }

        [Description("How long a superseded auto index should be kept")]
        [DefaultValue(15)]
        [TimeUnit(TimeUnit.Seconds)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.TimeBeforeDeletionOfSupersededAutoIndexInSec", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public TimeSetting TimeBeforeDeletionOfSupersededAutoIndex { get; protected set; }

        [Description("How long the database should wait before marking an auto index with the idle flag")]
        [DefaultValue(30)]
        [TimeUnit(TimeUnit.Minutes)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.TimeToWaitBeforeMarkingAutoIndexAsIdleInMin", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public TimeSetting TimeToWaitBeforeMarkingAutoIndexAsIdle { get; protected set; }

        [Description("EXPERT: Disable query optimizer generated indexes (auto-indexes). Dynamic queries will not be supported.")]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.DisableQueryOptimizerGeneratedIndexes", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public bool DisableQueryOptimizerGeneratedIndexes { get; protected set; }

        [Description("How long the database should wait before deleting an auto index with the idle flag")]
        [DefaultValue(72)]
        [TimeUnit(TimeUnit.Hours)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.TimeToWaitBeforeDeletingAutoIndexMarkedAsIdleInHrs", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public TimeSetting TimeToWaitBeforeDeletingAutoIndexMarkedAsIdle { get; protected set; }

        [Description("EXPERT: Set minimum number of map attempts after which batch will be canceled if running low on memory")]
        [DefaultValue(512)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.MinNumberOfMapAttemptsAfterWhichBatchWillBeCanceledIfRunningLowOnMemory", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int MinNumberOfMapAttemptsAfterWhichBatchWillBeCanceledIfRunningLowOnMemory { get; protected set; }

        [Description("EXPERT: Number of concurrent stopped batches if running low on memory")]
        [DefaultValue(2)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.NumberOfConcurrentStoppedBatchesIfRunningLowOnMemory", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int NumberOfConcurrentStoppedBatchesIfRunningLowOnMemory { get; protected set; }

        [Description("Number of seconds after which mapping will end even if there is more to map. By default we will map everything we can in single batch.")]
        [DefaultValue(-1)]
        [TimeUnit(TimeUnit.Seconds)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.MapTimeoutInSec", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public TimeSetting MapTimeout { get; protected set; }

        [Description("EXPERT: Maximum size that the query clause cache will utilize for caching partial query clauses, defaulting to 10% of the system memory on 64-bit machines.")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [SizeUnit((SizeUnit.Megabytes))]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.QueryClauseCache.SizeInMb", ConfigurationEntryScope.ServerWideOnly)]
        public Size QueryClauseCacheSize { get; protected set; }
        
        [Description("EXPERT: Disable the query clause cache for a server, database, or a single index.")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.QueryClauseCache.Disabled", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool QueryClauseCacheDisabled { get; protected set; }

        [Description("EXPERT: The frequency by which to scan the query clause cache for expired values.")]
        [DefaultValue(180)]
        [TimeUnit(TimeUnit.Seconds)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.QueryClauseCache.ExpirationScanFrequencyInSec", ConfigurationEntryScope.ServerWideOnly)]
        public TimeSetting QueryClauseCacheExpirationScanFrequency { get; protected set; }
        
        [Description("EXPERT: The number of recent queries that we will keep to identify repeated queries, relevant for caching.")]
        [DefaultValue(512)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.QueryClauseCache.RepeatedQueriesCount", ConfigurationEntryScope.ServerWideOnly)]
        public int QueryClauseCacheRepeatedQueriesCount { get; protected set; }
        
        [Description("EXPERT: The time frame for a query to repeat itself for us to consider it worth caching.")]
        [DefaultValue(300)]
        [TimeUnit(TimeUnit.Seconds)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.QueryClauseCache.RepeatedQueriesTimeFrameInSec", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public TimeSetting QueryClauseCacheRepeatedQueriesTimeFrame { get; protected set; }
        
        [Description("Maximum number of documents to be processed by the index per indexing batch. Cannot be less than 128. By default 'null' - no limit.")]
        [DefaultValue(null)]
        [MinValue(128)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.MapBatchSize", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int? MapBatchSize { get; protected set; }

        [Description("Number of minutes after which mapping will end even if there is more to map. This will only be applied if we pass the last etag we saw in the collection when the batch was started.")]
        [DefaultValue(15)]
        [TimeUnit(TimeUnit.Minutes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.MapTimeoutAfterEtagReachedInMin", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public TimeSetting MapTimeoutAfterEtagReached { get; protected set; }

        [Description("Max number of steps in the script execution of a JavaScript index")]
        [DefaultValue(10_000)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.MaxStepsForScript", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int MaxStepsForScript { get; set; }
        
        [Description("Enables calling 'eval' with custom code and function constructors taking function code as string")]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.AllowStringCompilation", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool AllowStringCompilation { get; set; }

        [Description("Time (in minutes) between auto-index cleanup")]
        [DefaultValue(10)]
        [TimeUnit(TimeUnit.Minutes)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.CleanupIntervalInMin", ConfigurationEntryScope.ServerWideOnly)]
        public TimeSetting CleanupInterval { get; set; }

        [Description("Smallest n-gram to generate when NGram analyzer is used")]
        [DefaultValue(2)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Lucene.Analyzers.NGram.MinGram", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        [ConfigurationEntry("Indexing.Analyzers.NGram.MinGram", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int MinGram { get; set; }

        [Description("Largest n-gram to generate when NGram analyzer is used")]
        [DefaultValue(6)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Lucene.Analyzers.NGram.MaxGram", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        [ConfigurationEntry("Indexing.Analyzers.NGram.MaxGram", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int MaxGram { get; set; }

        [Description("Managed allocations limit in an indexing batch after which the batch will complete and an index will continue by starting a new one")]
        [DefaultValue(2048)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.ManagedAllocationsBatchSizeLimitInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public Size? ManagedAllocationsBatchLimit { get; protected set; }
        
        [Description("Corax's unmanaged allocations limit in an indexing batch after which the batch will complete and an index will continue by starting a new one")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Corax.UnmanagedAllocationsBatchSizeLimitInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public Size? UnmanagedAllocationsBatchLimit { get; protected set; }

        [Description("EXPERT: The maximum number of distinct compiled query plans cached per query shape in the Corax query plan cache. Must be multiple of 16.")]
        [DefaultValue(32)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Corax.QueryPlanCache.MaxPlansPerQuery", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int CoraxMaxPlansPerQuery { get; protected set; }

        [Description("EXPERT: The maximum number of distinct query shapes tracked in the Corax query plan cache before a generation rotation evicts the oldest entries. Min: 32")]
        [DefaultValue(2048)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Corax.QueryPlanCache.MaxDistinctQueries", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int CoraxMaxDistinctQueryPlans { get; protected set; }

        [Description("DEBUG: Forces the execution strategy of Corax queries wherever the planner allows it. BitmapPipeline also forces the entry scan.")]
        [DefaultValue(null)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Corax.ForcedExecutionStrategy", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public ExecutionStrategy? CoraxForcedExecutionStrategy { get; protected set; }

        [Description("EXPERT: The maximum size in MB that we'll consider for segments merging")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Lucene.MaximumSizePerSegmentInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        [ConfigurationEntry("Indexing.MaximumSizePerSegmentInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public Size MaximumSizePerSegment { get; protected set; }

        [Description("EXPERT: Set how often index segments are merged into larger ones. The merge process will start when the number of segments in an index reaches this number. " +
                     "With smaller values, less RAM is used while indexing, and searches on unoptimized indexes are faster, but indexing speed is slower.")]
        [DefaultValue(10)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Lucene.MergeFactor", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        [ConfigurationEntry("Indexing.MergeFactor", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int MergeFactor { get; protected set; }

        [Description("EXPERT: The definition of a large segment in MB. We wont merge more than " + nameof(NumberOfLargeSegmentsToMergeInSingleBatch) + " in a single batch")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Lucene.LargeSegmentSizeToMergeInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        [ConfigurationEntry("Indexing.LargeSegmentSizeToMergeInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public Size LargeSegmentSizeToMerge { get; protected set; }

        [Description("EXPERT: Number of large segments (defined by " + nameof(LargeSegmentSizeToMerge) + ") to merge in a single batch")]
        [DefaultValue(2)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Lucene.NumberOfLargeSegmentsToMergeInSingleBatch", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        [ConfigurationEntry("Indexing.NumberOfLargeSegmentsToMergeInSingleBatch", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int NumberOfLargeSegmentsToMergeInSingleBatch { get; protected set; }

        [Description("EXPERT: How long will we let merges to run before we close the transaction")]
        [DefaultValue(15)]
        [TimeUnit(TimeUnit.Seconds)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Lucene.MaxTimeForMergesToKeepRunningInSec", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        [ConfigurationEntry("Indexing.MaxTimeForMergesToKeepRunningInSec", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public TimeSetting MaxTimeForMergesToKeepRunning { get; protected set; }

        [Description("Transaction size limit after which an index will stop and complete the current batch")]
        [DefaultValue(null)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.TransactionSizeLimitInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public Size? TransactionSizeLimit { get; protected set; }

        [Description("Transaction size limit, for encrypted database only, after which an index will stop and complete the current batch")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Encrypted.TransactionSizeLimitInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public Size? EncryptedTransactionSizeLimit { get; protected set; }

        [Description("Amount of scratch space that we allow to use for the index storage. After exceeding this limit the current indexing batch will complete and the index will force flush and sync storage environment.")]
        [DefaultValue(null)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.ScratchSpaceLimitInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public Size? ScratchSpaceLimit { get; protected set; }

        [Description("Maximum amount of scratch space that we allow to use for all index storages per server. After exceeding this limit the indexes will complete their current indexing batches and force flush and sync storage environments.")]
        [DefaultValue(null)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.GlobalScratchSpaceLimitInMb", ConfigurationEntryScope.ServerWideOnly)]
        public Size? GlobalScratchSpaceLimit { get; protected set; }

        [Description("Max time to wait when forcing the storage environment flush and sync after exceeding scratch space limit")]
        [DefaultValue(30)]
        [TimeUnit(TimeUnit.Seconds)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.MaxTimeToWaitAfterFlushAndSyncWhenExceedingScratchSpaceLimitInSec", ConfigurationEntryScope.ServerWideOnly)]
        [ConfigurationEntry("Indexing.MaxTimeToWaitAfterFlushAndSyncWhenExceedingScratchSpaceLimit", ConfigurationEntryScope.ServerWideOnly)]
        public TimeSetting MaxTimeToWaitAfterFlushAndSyncWhenExceedingScratchSpaceLimit { get; protected set; }

        [Description("Set how the indexing process should handle fields that are missing. When set to true, missing fields will be indexed with a null value.")]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.IndexMissingFieldsAsNull", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool IndexMissingFieldsAsNull { get; set; }

        [Description("Set how the indexing process should handle documents that are missing fields. When set to true, the indexing process will index documents even if they lack the fields that are supposed to be indexed.")]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.IndexEmptyEntries", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool IndexEmptyEntries { get; set; }

        [Description("Set how faulty indexes should behave on database startup when they are loaded. By default they are not started.")]
        [DefaultValue(ErrorIndexStartupBehaviorType.Default)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.ErrorIndexStartupBehavior", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public ErrorIndexStartupBehaviorType ErrorIndexStartupBehavior { get; set; }

        [Description("Indicates how indexes should behave on database startup when they are loaded. By default they are started immediately.")]
        [DefaultValue(IndexStartupBehaviorType.Default)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.IndexStartupBehavior", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public IndexStartupBehaviorType IndexStartupBehavior { get; set; }

        [Description("Set how many indexes can run concurrently on the server. Default: null (no limit).")]
        [DefaultValue(null)]
        [MinValue(1)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.MaxNumberOfConcurrentlyRunningIndexes", ConfigurationEntryScope.ServerWideOnly)]
        public int? MaxNumberOfConcurrentlyRunningIndexes { get; set; }

        [Description("Location of NuGet packages cache")]
        [DefaultValue("Packages/NuGet/Indexing")]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.NuGetPackagesPath", ConfigurationEntryScope.ServerWideOnly)]
        [ConfigurationEntry("Indexing.NuGet.PackagesPath", ConfigurationEntryScope.ServerWideOnly)]
        public PathSetting NuGetPackagesPath { get; set; }

        [Description("Default NuGet source URL")]
        [DefaultValue("https://api.nuget.org/v3/index.json")]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.NuGetPackageSourceUrl", ConfigurationEntryScope.ServerWideOnly)]
        [ConfigurationEntry("Indexing.NuGet.PackageSourceUrl", ConfigurationEntryScope.ServerWideOnly)]
        public string NuGetPackageSourceUrl { get; set; }

        [Description("Allow installation of NuGet prerelease packages")]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.NuGetAllowPreReleasePackages", ConfigurationEntryScope.ServerWideOnly)]
        [ConfigurationEntry("Indexing.NuGetAllowPreleasePackages", ConfigurationEntryScope.ServerWideOnly)]
        [ConfigurationEntry("Indexing.NuGet.AllowPreReleasePackages", ConfigurationEntryScope.ServerWideOnly)]
        [ConfigurationEntry("Indexing.NuGet.AllowPreleasePackages", ConfigurationEntryScope.ServerWideOnly)]
        public bool NuGetAllowPreReleasePackages { get; set; }
        
        [Description("Number of index history revisions to keep per index")]
        [DefaultValue(10)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.History.NumberOfRevisions", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int HistoryRevisionsNumber { get; set; }

        [Description("Default analyzer that will be used for fields.")]
        [DefaultValue(Constants.Documents.Indexing.Analyzers.Default)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Analyzers.Default", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public string DefaultAnalyzer { get; set; }

        [Description("Default analyzer that will be used for exact fields.")]
        [DefaultValue(Constants.Documents.Indexing.Analyzers.DefaultExact)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Analyzers.Exact.Default", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public string DefaultExactAnalyzer { get; set; }

        [Description("Default analyzer that will be used for search fields.")]
        [DefaultValue(Constants.Documents.Indexing.Analyzers.DefaultSearch)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Analyzers.Search.Default", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public string DefaultSearchAnalyzer { get; set; }

        [Description("How long the index should delay processing after new work is detected")]
        [DefaultValue(null)]
        [TimeUnit(TimeUnit.Milliseconds)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Throttling.TimeIntervalInMs", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public TimeSetting? ThrottlingTimeInterval { get; protected set; }

        [Description("Search engine for auto indexes")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Auto.SearchEngineType", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public SearchEngineType AutoIndexingEngineType { get; protected set; }

        [Description("Search engine for static indexes")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry(Constants.Configuration.Indexes.IndexingStaticSearchEngineType, ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public SearchEngineType StaticIndexingEngineType { get; protected set; }

        [Description("Corax index compression max documents used for dictionary creation.")]
        [DefaultValue(100000)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Corax.DocumentsLimitForCompressionDictionaryCreation", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int DocumentsLimitForCompressionDictionaryCreation { get; protected set; }
        
        public Lazy<AnalyzerFactory> DefaultAnalyzerType { get; private set; }

        public Lazy<AnalyzerFactory> DefaultExactAnalyzerType { get; private set; }

        public Lazy<AnalyzerFactory> DefaultSearchAnalyzerType { get; private set; }

        [Description("EXPERT: Allows to open an index without checking if current Database ID matched the one for which index was created.")]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.SkipDatabaseIdValidationOnIndexOpening", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public bool SkipDatabaseIdValidationOnIndexOpening { get; set; }

        [Description("Time since last query after which a deep cleanup can be executed and additional items will be released (e.g. readers).")]
        [DefaultValue(10)]
        [TimeUnit(TimeUnit.Minutes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.TimeSinceLastQueryAfterWhichDeepCleanupCanBeExecutedInMin", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public TimeSetting TimeSinceLastQueryAfterWhichDeepCleanupCanBeExecuted { get; set; }

        [Description("Require database admin clearance to deploy JavaScript indexes")]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.Static.RequireAdminToDeployJavaScriptIndexes", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public bool RequireAdminToDeployJavaScriptIndexes { get; set; }
        
        [Description("Order by score automatically when boosting is inside index definition or query.")]
        [DefaultValue(true)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.OrderByScoreAutomaticallyWhenBoostingIsInvolved", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool OrderByScoreAutomaticallyWhenBoostingIsInvolved { get; set; }
        
        [Description("EXPERT: Use compound file in merging")]
        [DefaultValue(true)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Lucene.UseCompoundFileInMerging", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        [ConfigurationEntry("Indexing.UseCompoundFileInMerging", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool LuceneUseCompoundFileInMerging { get; set; }
        
        [Description("Lucene index input")]
        [DefaultValue(LuceneIndexInputType.Buffered)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Lucene.IndexInputType", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public LuceneIndexInputType LuceneIndexInput { get; set; }
        
        [Description("Max time to wait when forcing the storage environment flush and sync when replacing side-by-side index.")]
        [DefaultValue(30)]
        [TimeUnit(TimeUnit.Seconds)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.MaxTimeToWaitAfterFlushAndSyncWhenReplacingSideBySideIndexInSec", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public TimeSetting MaxTimeToWaitAfterFlushAndSyncWhenReplacingSideBySideIndex { get; protected set; }

        [Description("Minimum total size of journals to run flush and sync when replacing side by side index.")]
        [DefaultValue(512)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.MinimumTotalSizeOfJournalsToRunFlushAndSyncWhenReplacingSideBySideIndexInMb",
            ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public Size MinimumTotalSizeOfJournalsToRunFlushAndSyncWhenReplacingSideBySideIndex { get; set; }
        
        [Description("Sort by ticks when field contains dates. When sorting in descending order, null dates are returned at the end with this option enabled.")]
        [DefaultValue(true)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.OrderByTicksAutomaticallyWhenDatesAreInvolved", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool OrderByTicksAutomaticallyWhenDatesAreInvolved { get; set; }

        [Description("EXPERT: Controls how many terms we'll keep in the cache for each field. Higher values reduce the memory usage at the expense of increased search time for each term.")]
        [DefaultValue(1)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Lucene.ReaderTermsIndexDivisor", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int ReaderTermsIndexDivisor { get; set; }
        
        [Description("Include score value in the metadata when sorting by score. Disabling this option could enhance query performance.")]
        [ConfigurationEntry("Indexing.Corax.IncludeDocumentScore", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        public bool CoraxIncludeDocumentScore { get; set; }
        
        [Description("Include spatial information in the metadata when sorting by distance. Disabling this option could enhance query performance.")]
        [ConfigurationEntry("Indexing.Corax.IncludeSpatialDistance", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        public bool CoraxIncludeSpatialDistance { get; set; }
        

        [Description("The maximum amount of memory Corax can use when materialising a faceted-query base filter into a HashSet before switching to the streaming scan fallback.")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Corax.MaxMemoizationSizeInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]  // old name, kept for backward compat; must come first so the new name wins when both are set
        [ConfigurationEntry("Indexing.Corax.MaxFacetQueryFilterSizeInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public Size MaxFacetQueryFilterSize { get; set; }

        [Description("Expert: The maximum amount of MB that we'll allocate for training indexing dictionaries.")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Corax.MaxAllocationsAtDictionaryTrainingInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public Size MaxAllocationsAtDictionaryTraining { get; protected set; }
        
        [Description("The default mode of the index reset operation.")]
        [ConfigurationEntry("Indexing.ResetMode", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        [DefaultValue(IndexResetMode.InPlace)]
        [IndexUpdateType(IndexUpdateType.None)]
        public IndexResetMode ResetMode { get; set; }

        [Description("The default complex field indexing behavior for static Corax indexes.")]
        [DefaultValue(CoraxComplexFieldIndexingBehavior.Throw)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Corax.Static.ComplexFieldIndexingBehavior", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public CoraxComplexFieldIndexingBehavior CoraxStaticIndexComplexFieldIndexingBehavior { get; protected set; }

        [Description("Suppress the validation that rejects Corax compound fields whose first source field uses a tokenizing or user-custom analyzer. When set to true, the validation logs a warning instead of failing index creation. Compound fields that are not compatible with the configured analyzer will still not be populated at indexing time.")]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Corax.IgnoreInvalidTokenizedCompoundFields", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool CoraxIgnoreInvalidTokenizedCompoundFields { get; set; }

        [Description("Interval of saving elapsed time from last query in an idle index")]
        [DefaultValue(10)]
        [MinValue(1)]
        [TimeUnit(TimeUnit.Minutes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.ElapsedSinceQueriedPersistIntervalInMin", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public TimeSetting ElapsedSinceQueriedPersistInterval { get; set; }
        
        [Description("The default minimum similarity for vector search (0.0f - 1.0f, default is 0f)")]
        [DefaultValue(0f)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Corax.VectorSearch.DefaultMinimumSimilarity", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public float CoraxVectorSearchDefaultMinimumSimilarity { get; protected set; }
        
        [Description("The default number of edges created for a vector during vector indexing.")]
        [DefaultValue(12)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Corax.VectorSearch.DefaultNumberOfEdges", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int CoraxVectorDefaultNumberOfEdges { get; protected set; }
        
        [Description("The default number of candidates (potential neighboring vectors) that RavenDB evaluates during vector indexing.")]
        [DefaultValue(16)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Corax.VectorSearch.DefaultNumberOfCandidatesForIndexing", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int CoraxVectorDefaultNumberOfCandidatesForIndexing { get; protected set; }
        
        [Description("The default maximum number of vectors that we will return from a graph search.")]
        [DefaultValue(16)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Corax.VectorSearch.DefaultNumberOfCandidatesForQuerying", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int CoraxVectorDefaultNumberOfCandidatesForQuerying { get; protected set; }
        
        [Description("Order by score automatically when vector.search is inside query.")]
        [DefaultValue(true)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Corax.VectorSearch.OrderByScoreAutomatically", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool CoraxVectorSearchOrderByScoreAutomatically { get; set; }
        
        [Description("Maximum number of threads that will be used for generating embedding from text locally.")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.Corax.VectorSearch.MaxNumberOfThreadsForLocalEmbeddingsGeneration", ConfigurationEntryScope.ServerWideOnly)]
        public int MaxNumberOfThreadsForLocalEmbeddingsGeneration { get; set; }

        [Description("Expert: The maximum number of concurrent batches for HNSW distance computation acceleration.")]
        [DefaultValue(512)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Corax.VectorSearch.MaximumConcurrentBatchesForHnswAcceleration", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int MaximumConcurrentBatchesForHnswAcceleration { get; set; }

        [Description("Expert: The threshold of filter match count for vector scanning instead approximate search.")]
        [DefaultValue(1024)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Corax.VectorSearch.VectorSearchScanningThreshold", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public int CoraxVectorSearchScanningThreshold { get; set; }

        [Description("The maximum amount of memory for the HNSW vector search node cache per index. " +
                     "This cache pre-loads upper-level graph nodes to accelerate vector queries. " +
                     "Changing this value does not require re-indexing.")]
        [DefaultValue(10)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Corax.VectorSearch.CacheSizeInMb", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public Size CoraxVectorSearchCacheSize { get; set; }

        [Description("Use default search analyzer for dynamic fields if not set explicitly.")]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Querying.UseSearchAnalyzerForDynamicFieldsIfNotSetExplicitlyInSearchQuery", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool UseSearchAnalyzerForDynamicFieldsIfNotSetExplicitlyInSearchQuery { get; protected set; }
        
        // Backward-compatibility
        [Description("[OBSOLETE] Use: 'Indexing.Querying.Corax.NullsSortMode' instead.")]
        [DefaultValue(null)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Querying.Corax.NullFirst", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool? NullFirstLegacy
        {
            get => _nullFirstLegacy;
            protected set
            {
                _nullFirstLegacy = value;
                if (value.HasValue)
                    NullsSortMode = value.Value ? NullsSortMode.NullsSmallest : NullsSortMode.NullsLargest;
            }
        }
        private bool? _nullFirstLegacy;

        [Description("Corax: when set to Smallest, null values are treated as the smallest possible key (so they sort first in ascending order, last in descending order).")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [IndexUpdateType(IndexUpdateType.Refresh)]
        [ConfigurationEntry("Indexing.Querying.Corax.NullsSortMode", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public NullsSortMode NullsSortMode { get; protected set; } = NullsSortMode.NullsSmallest;
        
        [Description("EXPERT: Disable shared journals between indexes.")]
        [DefaultValue(false)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.Storage.DisableSharedJournals", ConfigurationEntryScope.ServerWideOrPerDatabaseOrPerIndex)]
        public bool DisableSharedJournals { get; set; }
        
        [Description("EXPERT: Minimum amount of additional journals writes from indexes that we will merge before we'll let the transaction merger run. Higher values here means higher latency but better throughput")]
        [DefaultValue(8)]
        [IndexUpdateType(IndexUpdateType.Reset)]
        [ConfigurationEntry("Indexing.Storage.MinimumSharedJournalsMergeCount", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int MinimumSharedJournalsMergeCount { get; set; }

        [Description("Max size of the journals shared between indexes.")]
        [DefaultValue(2048)]
        [SizeUnit(SizeUnit.Megabytes)]
        [IndexUpdateType(IndexUpdateType.None)]
        [ConfigurationEntry("Indexing.Storage.MaxSharedJournalFileSizeInMb", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public Size MaxSharedJournalFileSize { get; set; }

        protected override void ValidateProperty(PropertyInfo property)
        {
            base.ValidateProperty(property);

            var updateTypeAttribute = property.GetCustomAttribute<IndexUpdateTypeAttribute>();
            if (updateTypeAttribute == null)
                throw new InvalidOperationException($"No {nameof(IndexUpdateTypeAttribute)} available for '{property.Name}' property.");
        }

        public override void Initialize(IConfigurationRoot settings, HashSet<string> settingsNames, IConfigurationRoot serverWideSettings, HashSet<string> serverWideSettingsNames, ResourceType type, string resourceName)
        {
            base.Initialize(settings, settingsNames, serverWideSettings, serverWideSettingsNames, type, resourceName);

            InitializeAnalyzers(resourceName);
        }

        public void InitializeAnalyzers(string resourceName)
        {
            DefaultAnalyzerType = new Lazy<AnalyzerFactory>(() => LuceneIndexingExtensions.GetAnalyzerType("@default", DefaultAnalyzer, resourceName));
            DefaultExactAnalyzerType = new Lazy<AnalyzerFactory>(() => LuceneIndexingExtensions.GetAnalyzerType("@default", DefaultExactAnalyzer, resourceName));
            DefaultSearchAnalyzerType = new Lazy<AnalyzerFactory>(() => LuceneIndexingExtensions.GetAnalyzerType("@default", DefaultSearchAnalyzer, resourceName));
        }

        public bool IsSharedJournalsPath(string path)
        {
            var pathSetting = new PathSetting(path);
            return SharedJournalsPath.Equals(pathSetting);
        }

        public enum ErrorIndexStartupBehaviorType
        {
            Default,
            Start,
            ResetAndStart
        }

        public enum IndexStartupBehaviorType
        {
            Default,
            Immediate,
            Pause,
            Delay
        }

        public enum CoraxComplexFieldIndexingBehavior
        {
            None,
            Throw,
            Skip
        }
    }
}

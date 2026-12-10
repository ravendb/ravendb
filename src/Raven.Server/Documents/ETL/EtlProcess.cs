using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading;
using Raven.Client.Documents.Changes;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.Counters;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.ETL.ElasticSearch;
using Raven.Client.Documents.Operations.ETL.OLAP;
using Raven.Client.Documents.Operations.ETL.Queue;
using Raven.Client.Documents.Operations.ETL.Snowflake;
using Raven.Client.Documents.Operations.ETL.SQL;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.Exceptions.Documents.Patching;
using Raven.Client.Json.Serialization;
using Raven.Client.ServerWide;
using Raven.Client.Util;
using Raven.Server.Documents.ETL.Metrics;
using Raven.Server.Documents.ETL.Providers.AI;
using Raven.Server.Documents.ETL.Providers.AI.Embeddings;
using Raven.Server.Documents.ETL.Providers.AI.GenAi;
using Raven.Server.Documents.ETL.Providers.AI.GenAi.Test;
using Raven.Server.Documents.ETL.Providers.ElasticSearch;
using Raven.Server.Documents.ETL.Providers.OLAP;
using Raven.Server.Documents.ETL.Providers.OLAP.Test;
using Raven.Server.Documents.ETL.Providers.Queue;
using Raven.Server.Documents.ETL.Providers.Queue.AmazonSqs;
using Raven.Server.Documents.ETL.Providers.Queue.AzureQueueStorage;
using Raven.Server.Documents.ETL.Providers.Queue.Kafka;
using Raven.Server.Documents.ETL.Providers.Queue.RabbitMq;
using Raven.Server.Documents.ETL.Providers.Raven;
using Raven.Server.Documents.ETL.Providers.Raven.Test;
using Raven.Server.Documents.ETL.Providers.RelationalDatabase.Common;
using Raven.Server.Documents.ETL.Providers.RelationalDatabase.Snowflake;
using Raven.Server.Documents.ETL.Providers.RelationalDatabase.SQL;
using Raven.Server.Documents.ETL.Stats;
using Raven.Server.Documents.ETL.Test;
using Raven.Server.Documents.Replication.ReplicationItems;
using Raven.Server.Documents.TimeSeries;
using Raven.Server.NotificationCenter.Notifications;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Commands.ETL;
using Raven.Server.ServerWide.Context;
using Raven.Server.ServerWide.Memory;
using Raven.Server.Utils;
using Sparrow;
using Sparrow.LowMemory;
using Sparrow.Server.Logging;
using Sparrow.Server.Utils;
using Sparrow.Threading;
using Sparrow.Utils;
using Size = Sparrow.Size;
using Raven.Server.Documents.TasksErrors;

namespace Raven.Server.Documents.ETL
{
    public abstract class EtlProcess : IDisposable
    {
        public string Tag { get; protected set; }

        public abstract EtlType EtlType { get; }

        public TaskCategory TaskCategory => TaskTypeExtensions.GetTaskCategoryFromEtlType(EtlType);

        public virtual string EtlSubType { get; }

        public abstract long TaskId { get; }

        public EtlProcessStatistics Statistics { get; protected set; }

        public EtlMetricsCountersManager Metrics { get; protected set; }

        public string Name { get; protected set; }

        public string ConfigurationName { get; protected set; }

        public string TransformationName { get; protected set; }

        public TimeSpan? FallbackTime { get; protected set; }

        protected abstract RavenLogger Logger { get; }

        public abstract void Start(string reason);

        public abstract void Stop(string reason);

        public abstract void Dispose();

        public abstract void Reset();

        private volatile bool _hasState;

        internal void OnStateRead(bool exists)
        {
            if (exists)
            {
                _hasState = true;
                return;
            }

            // until the process writes its first state (after its first batch that processed documents), a missing state is not a reset
            if (_hasState == false)
                return;

            _hasState = false;
            Reset();
        }

        public abstract void NotifyAboutWork(DatabaseChange change);

        public abstract bool ShouldTrackCounters();

        public abstract bool ShouldTrackTimeSeries();

        public virtual bool ShouldTrackDocumentTombstones()
        {
            return true;
        }

        public abstract EtlPerformanceStats[] GetPerformanceStats();

        public abstract IEtlStatsAggregator GetLatestPerformanceStats();

        public abstract OngoingTaskConnectionStatus GetConnectionStatus();

        public abstract EtlProcessProgress GetProgress(DocumentsOperationContext documentsContext);

        internal abstract bool IsRunning { get; }

        public static EtlProcessState GetProcessState(DocumentDatabase database, string configurationName, string transformationName)
        {
            var databaseName = ShardHelper.ToDatabaseName(database.Name);
            return GetProcessState(database.ServerStore, databaseName, configurationName, transformationName);
        }

        public static EtlProcessState GetProcessState(ServerStore serverStore, string database, string configurationName, string transformationName)
        {
            return GetProcessState(serverStore, database, configurationName, transformationName, out _);
        }

        protected static EtlProcessState GetProcessState(ServerStore serverStore, string database, string configurationName, string transformationName, out bool exists)
        {
            using (serverStore.ContextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (context.OpenReadTransaction())
            {
                var stateBlittable = serverStore.Cluster.Read(context, EtlProcessState.GenerateItemName(database, configurationName, transformationName));

                exists = stateBlittable != null;
                if (exists)
                {
                    return JsonDeserializationClient.EtlProcessState(stateBlittable);
                }

                return new EtlProcessState();
            }
        }
        
        public static string GetProcessName(string configurationName, string transformationName) => $"{configurationName}/{transformationName}";

        protected readonly ManualResetEventSlim ForceBatchRetryEvent = new ManualResetEventSlim();

        public void ForceBatchRetry()
        {
            if (Logger.IsInfoEnabled)
                Logger.Info($"Forced batch retry was requested for {Tag} process: '{Name}'.");

            FallbackTime = null;
            ForceBatchRetryEvent.Set();
        }
    }

    public abstract class EtlProcess<TExtracted, TTransformed, TConfiguration, TConnectionString, TStatsScope, TEtlPerformanceOperation> : EtlProcess, ILowMemoryHandler where TExtracted : ExtractedItem
        where TConfiguration : EtlConfiguration<TConnectionString>
        where TConnectionString : ConnectionString
        where TStatsScope : AbstractEtlStatsScope<TStatsScope, TEtlPerformanceOperation>
        where TEtlPerformanceOperation : EtlPerformanceOperation
    {
        private static readonly Size DefaultMaximumMemoryAllocation = new Size(32, SizeUnit.Megabytes);
        internal const int MinBatchSize = 64;

        protected readonly ManualResetEventSlim _waitForChanges = new ManualResetEventSlim();
        private CancellationTokenSource _cts;
        private readonly HashSet<string> _collections;

        private readonly ConcurrentQueue<IEtlStatsAggregator> _lastEtlStats =
            new ConcurrentQueue<IEtlStatsAggregator>();

        private Size _currentMaximumAllowedMemory = DefaultMaximumMemoryAllocation;
        private NativeMemory.ThreadStats _threadAllocations;
        private PoolOfThreads.LongRunningWork _longRunningWork;
        private readonly MultipleUseFlag _lowMemoryFlag = new MultipleUseFlag();
        private IEtlStatsAggregator _lastStats;
        private int _statsId;

        private TestMode _testMode;

        protected readonly Transformation Transformation;
        protected override RavenLogger Logger { get; }
        protected readonly DocumentDatabase Database;
        protected EtlProcessState LastProcessState;

        private readonly ServerStore _serverStore;

        public readonly TConfiguration Configuration;

        internal override bool IsRunning => _longRunningWork != null;

        protected EtlProcess(Transformation transformation, TConfiguration configuration, DocumentDatabase database, ServerStore serverStore, string tag)
        {
            Transformation = transformation;
            Configuration = configuration;
            _cts = CancellationTokenSource.CreateLinkedTokenSource(database.DatabaseShutdown);
            Tag = tag;
            ConfigurationName = Configuration.Name;
            TransformationName = Transformation.Name;
            Name = GetProcessName(Configuration.Name, Transformation.Name);
            Logger = database.Loggers.GetLogger(GetType());
            Database = database;
            _serverStore = serverStore;
            Statistics = new EtlProcessStatistics(Tag, Name, Database.NotificationCenter, Database.Configuration.Etl);

            if (transformation.ApplyToAllDocuments == false)
                _collections = new HashSet<string>(Transformation.Collections, StringComparer.OrdinalIgnoreCase);

            LastProcessState = GetProcessState(serverStore, ShardHelper.ToDatabaseName(database.Name), Configuration.Name, Transformation.Name, out var hasState);
            OnStateRead(hasState);
        }

        protected CancellationToken CancellationToken => _cts.Token;

        protected abstract IEnumerator<TExtracted> ConvertDocsEnumerator(DocumentsOperationContext context, IEnumerator<Document> docs, string collection);

        protected abstract IEnumerator<TExtracted> ConvertTombstonesEnumerator(DocumentsOperationContext context, IEnumerator<Tombstone> tombstones, string collection, bool trackAttachments);

        protected abstract IEnumerator<TExtracted> ConvertAttachmentTombstonesEnumerator(DocumentsOperationContext context, IEnumerator<Tombstone> tombstones, List<string> collections);

        protected abstract IEnumerator<TExtracted> ConvertCountersEnumerator(DocumentsOperationContext context, IEnumerator<CounterGroupDetail> counters, string collection);

        protected abstract IEnumerator<TExtracted> ConvertTimeSeriesEnumerator(DocumentsOperationContext context, IEnumerator<TimeSeriesSegmentEntry> timeSeries, string collection);

        protected abstract IEnumerator<TExtracted> ConvertTimeSeriesDeletedRangeEnumerator(DocumentsOperationContext context, IEnumerator<TimeSeriesDeletedRangeItem> timeSeries, string collection);

        protected abstract bool ShouldTrackAttachmentTombstones();

        public override long TaskId => Configuration.TaskId;

        private void Extract(DocumentsOperationContext context, ExtractedItemsEnumerator<TExtracted, TStatsScope, TEtlPerformanceOperation> merged, long fromEtag, EtlItemType type, AbstractEtlStatsScope<TStatsScope, TEtlPerformanceOperation> stats, DisposableScope scope)
        {
            switch (type)
            {
                case EtlItemType.Document:
                    ExtractDocuments(context, merged, fromEtag, stats, scope);
                    break;
                case EtlItemType.CounterGroup:
                    ExtractCounters(context, merged, fromEtag, stats, scope);
                    break;
                case EtlItemType.TimeSeries:
                    ExtractTimeSeries(context, merged, fromEtag, stats, scope);
                    break;
                default:
                    throw new NotSupportedException($"Invalid ETL item type: {type}");
            }
        }

        private void ExtractDocuments(
            DocumentsOperationContext context,
            ExtractedItemsEnumerator<TExtracted, TStatsScope, TEtlPerformanceOperation> merged,
            long fromEtag,
            AbstractEtlStatsScope<TStatsScope, TEtlPerformanceOperation> stats,
            DisposableScope scope)
        {

            if (Transformation.ApplyToAllDocuments)
            {
                var docs = Database.DocumentsStorage.GetDocumentsFrom(context, fromEtag, 0, long.MaxValue).GetEnumerator();
                scope.EnsureDispose(docs);
                merged.AddEnumerator(ConvertDocsEnumerator(context, docs, null));

                // when collection isn't specified this will get the tombstones for docs, attachments & revisions in a single enumerator
                // otherwise we will handle attachment and documents in a dedicated enumerator

                if (ShouldTrackDocumentTombstones())
                {
                    var tombstones = Database.DocumentsStorage.GetTombstonesFrom(context, fromEtag, 0, long.MaxValue).GetEnumerator();
                    scope.EnsureDispose(tombstones);
                    merged.AddEnumerator(ConvertTombstonesEnumerator(context, tombstones, null, trackAttachments: ShouldTrackAttachmentTombstones()));
                }
            }
            else
            {
                foreach (var collection in Transformation.Collections)
                {
                    var docs = Database.DocumentsStorage.GetDocumentsFrom(context, collection, fromEtag, 0, long.MaxValue).GetEnumerator();
                    scope.EnsureDispose(docs);
                    merged.AddEnumerator(ConvertDocsEnumerator(context, docs, collection));

                    if (ShouldTrackDocumentTombstones())
                    {
                        var tombstones = Database.DocumentsStorage.GetTombstonesFrom(context, collection, fromEtag, 0, long.MaxValue).GetEnumerator();
                        scope.EnsureDispose(tombstones);
                        merged.AddEnumerator(ConvertTombstonesEnumerator(context, tombstones, collection, trackAttachments: false));
                    }
                }

                if (ShouldTrackAttachmentTombstones())
                {
                    var attachmentTombstones = Database.DocumentsStorage.GetAttachmentTombstonesFrom(context, fromEtag, 0, long.MaxValue).GetEnumerator();
                    scope.EnsureDispose(attachmentTombstones);
                    merged.AddEnumerator(ConvertAttachmentTombstonesEnumerator(context, attachmentTombstones, Transformation.Collections));
                }
            }
        }

        private void ExtractCounters(DocumentsOperationContext context,
            ExtractedItemsEnumerator<TExtracted, TStatsScope, TEtlPerformanceOperation> merged,
            long fromEtag,
            AbstractEtlStatsScope<TStatsScope, TEtlPerformanceOperation> stats,
            DisposableScope scope)
        {
            if (Transformation.ApplyToAllDocuments)
            {
                var counters = Database.DocumentsStorage.CountersStorage.GetCountersFrom(context, fromEtag, 0, long.MaxValue).GetEnumerator();
                scope.EnsureDispose(counters);
                merged.AddEnumerator(ConvertCountersEnumerator(context, counters, null));
            }
            else
            {
                foreach (var collection in Transformation.Collections)
                {
                    var counters = Database.DocumentsStorage.CountersStorage.GetCountersFrom(context, collection, fromEtag, 0, long.MaxValue).GetEnumerator();
                    scope.EnsureDispose(counters);
                    merged.AddEnumerator(ConvertCountersEnumerator(context, counters, collection));
                }
            }
        }

        private void ExtractTimeSeries(DocumentsOperationContext context,
            ExtractedItemsEnumerator<TExtracted, TStatsScope, TEtlPerformanceOperation> merged,
            long fromEtag,
            AbstractEtlStatsScope<TStatsScope, TEtlPerformanceOperation> stats,
            DisposableScope scope)
        {
            if (Transformation.ApplyToAllDocuments)
            {
                var timeSeries = Database.DocumentsStorage.TimeSeriesStorage.GetTimeSeriesFrom(context, fromEtag, long.MaxValue, TimeSeriesSegmentEntryFields.ForEtl).GetEnumerator();
                scope.EnsureDispose(timeSeries);
                merged.AddEnumerator(ConvertTimeSeriesEnumerator(context, timeSeries, null));

                var deletedRanges = Database.DocumentsStorage.TimeSeriesStorage.GetDeletedRangesFrom(context, fromEtag).GetEnumerator();
                scope.EnsureDispose(deletedRanges);
                merged.AddEnumerator(ConvertTimeSeriesDeletedRangeEnumerator(context, deletedRanges, null));
            }
            else
            {
                foreach (var collection in Transformation.Collections)
                {
                    var timeSeries = Database.DocumentsStorage.TimeSeriesStorage.GetTimeSeriesFrom(context, collection, fromEtag, long.MaxValue, TimeSeriesSegmentEntryFields.ForEtl).GetEnumerator();
                    scope.EnsureDispose(timeSeries);
                    merged.AddEnumerator(ConvertTimeSeriesEnumerator(context, timeSeries, collection));

                    var deletedRanges = Database.DocumentsStorage.TimeSeriesStorage.GetDeletedRangesFrom(context, collection, fromEtag).GetEnumerator();
                    scope.EnsureDispose(deletedRanges);
                    merged.AddEnumerator(ConvertTimeSeriesDeletedRangeEnumerator(context, deletedRanges, collection));
                }
            }
        }

        protected abstract EtlTransformer<TExtracted, TTransformed, TStatsScope, TEtlPerformanceOperation> GetTransformer(DocumentsOperationContext context, TStatsScope stats);

        public IEnumerable<TTransformed> Transform(IEnumerable<TExtracted> items, DocumentsOperationContext context, TStatsScope stats, EtlProcessState state)
        {
            using (var transformer = GetTransformer(context, stats))
            {
                try
                {
                    transformer.Initialize(debugMode: _testMode != null);
                }
                catch (JavaScriptParseException e)
                {
                    HandleTransformationScriptParseException(stats, e);

                    return transformer.GetTransformedResults();
                }

                var batchSize = 0;
                var extractedItemsSize = 0;

                var batchStopped = false;

                foreach (var item in items)
                {
                    Database.ForTestingPurposes?.OnEtlItemExtracted?.Invoke(this, item, _statsId); // _statsId == current batch's EtlPerformanceStats.Id

                    extractedItemsSize++;
                    var changeVector = context.GetChangeVector(item.ChangeVector);

                    if (item.Filtered)
                    {
                        stats.RecordChangeVector(context, changeVector);
                        stats.RecordLastFilteredOutEtag(item.Etag, item.Type);

                        item.Dispose();

                        continue;
                    }

                    stats.RecordLastExtractedEtag(item.Etag, item.Type);

                    CancellationToken.ThrowIfCancellationRequested();

                    if (AlreadyLoadedByDifferentNode(item, state))
                    {
                        stats.RecordChangeVector(context, changeVector);
                        stats.RecordLastFilteredOutEtag(item.Etag, item.Type);

                        item.Dispose();

                        if (extractedItemsSize % (Database.Configuration.Etl.MaxNumberOfExtractedItems ?? 8192) == 0)
                        {
                            if (CanContinueBatch(stats, item, extractedItemsSize, context) == false)
                            {
                                batchStopped = true;
                                break;
                            }
                        }

                        continue;
                    }

                    if (Transformation.ApplyToAllDocuments &&
                        item.Type == EtlItemType.Document &&
                        CollectionName.IsHiLoCollection(item.CollectionFromMetadata) &&
                        ShouldFilterOutHiLoDocument())
                    {
                        stats.RecordChangeVector(context, changeVector);
                        stats.RecordLastFilteredOutEtag(item.Etag, item.Type);

                        item.Dispose();

                        continue;
                    }

                    using (stats.For(EtlOperations.Transform))
                    {
                        try
                        {
                            transformer.Transform(item, stats, state);

                            Statistics.TransformationSuccess();

                            stats.RecordTransformedItem(item.Type, item.IsDelete);
                            stats.RecordLastTransformedEtag(item.Etag, item.Type);
                            stats.RecordChangeVector(context, changeVector);

                            batchSize++;

                            if (CanContinueBatch(stats, item, batchSize, context) == false)
                            {
                                batchStopped = true;
                                break;
                            }
                        }
                        catch (JavaScriptParseException e)
                        {
                            HandleTransformationScriptParseException(stats, e);
                            break;
                        }
                        catch (Exception e)
                        {
                            Statistics.RecordItemTransformationError(e, item.DocumentId);

                            stats.RecordTransformationError();
                            stats.RecordChangeVector(context, changeVector);
                            stats.RecordLastTransformationErrorEtag(item.Etag);

                            if (Logger.IsWarnEnabled)
                                Logger.Warn($"Could not process ETL script for '{Name}', skipping document: {item.DocumentId}", e);

                            if (CanContinueBatch(stats, item, extractedItemsSize, context) == false)
                            {
                                batchStopped = true;
                                break;
                            }
                        }
                    }
                }

                if (batchStopped == false && stats.HasBatchTransformationCompleteReason() == false)
                {
                    stats.RecordBatchTransformationCompleteReason("No more items to process");
                }

                _testMode?.DebugOutput.AddRange(transformer.GetDebugOutput());

                return transformer.GetTransformedResults();
            }
        }

        private void HandleTransformationScriptParseException(TStatsScope stats, Exception e)
        {
            var message = $"[{Name}] Could not parse transformation script. Stopping ETL process.";
            var messageWithException = $"{message}: {e}";

            if (Logger.IsWarnEnabled)
                Logger.Warn(message, e);

            Statistics.SetProcessHealthStatusToFailedOnScriptParseError();
            RecordConfigurationError(messageWithException);
            
            stats.RecordBatchTransformationCompleteReason(message);
            stats.RecordTransformationError();

            Stop(reason: message);
        }

        public bool Load(IEnumerable<TTransformed> items, DocumentsOperationContext context, TStatsScope stats)
        {
            using (var loadScope = stats.For(EtlOperations.Load))
            {
                try
                {
                    var count = LoadInternal(items, context, loadScope);

                    stats.RecordLastLoadedEtag(stats.LastTransformedEtags.Values.Max());

                    Statistics.LoadSuccess(count);

                    stats.RecordLoadSuccess(count);

                    return true;
                }
                catch (Exception e)
                {
                    if (CancellationToken.IsCancellationRequested == false)
                    {
                        string msg = LoadFailureMessage;
                        var messageWithException = $"{msg}: {e}";

                        if (Logger.IsWarnEnabled)
                        {
                            Logger.Warn(msg, e);
                        }

                        stats.RecordLoadFailure();
                        stats.RecordBatchStopReason(messageWithException);

                        EnterFallbackMode(e, Statistics.LastLoadErrorTime);
                        
                        var count = stats.NumberOfExtractedItems.Sum(x => x.Value);
                        RecordLoadError(messageWithException, LoadErrorStep, count);
                    }

                    return false;
                }
            }
        }

        protected virtual string LoadFailureMessage => $"Failed to load transformed data for '{Name}'";

        protected TaskErrorStep LoadErrorStep { get; set; } = TaskErrorStep.Load;

        protected IDisposable EnterLoadStep(TaskErrorStep step)
        {
            var previousStep = LoadErrorStep;
            LoadErrorStep = step;
            return new DisposableAction(() => LoadErrorStep = previousStep);
        }

        protected virtual void EnterFallbackMode(Exception ex, DateTime? lastErrorTime)
        {
            var now = Database.Time.GetUtcNow();
            
            if (Database.ForTestingPurposes?.EtlFallbackTime.HasValue == true)
            {
                FallbackTime = Database.ForTestingPurposes.EtlFallbackTime.Value;
                Statistics.NextBatchRetryTime = now + FallbackTime;
                
                return;
            }
            
            if (lastErrorTime == null)
                FallbackTime = TimeSpan.FromSeconds(5);
            else
            {
                // double the fallback time (but don't cross Etl.MaxFallbackTime)
                var secondsSinceLastError = (now - lastErrorTime.Value).TotalSeconds;

                // Jitter: add up to 10% random variation to avoid synchronized retries
                // across multiple ETL processes when a shared destination goes down.
                var baseSeconds = Math.Min(Database.Configuration.Etl.MaxFallbackTime.AsTimeSpan.TotalSeconds, Math.Max(5, secondsSinceLastError * 2));
                var jitter = baseSeconds * Random.Shared.NextDouble() * 0.1;
                FallbackTime = TimeSpan.FromSeconds(baseSeconds + jitter);
            }
            
            Statistics.NextBatchRetryTime = now + FallbackTime;
        }

        protected abstract int LoadInternal(IEnumerable<TTransformed> items, DocumentsOperationContext context, TStatsScope scope);

        private bool CanContinueBatch(TStatsScope stats, TExtracted currentItem, int batchSize, DocumentsOperationContext ctx)
        {
            if (_serverStore.Server.CpuCreditsBalance.BackgroundTasksAlertRaised.IsRaised())
            {
                var reason = $"Stopping the batch after {stats.Duration} because the CPU credits balance is almost completely used";

                if (Logger.IsDebugEnabled)
                    Logger.Debug($"[{Name}] {reason}");

                stats.RecordBatchTransformationCompleteReason(reason);

                return false;
            }

            if (ExtractionLimitReached(ctx, stats, currentItem, batchSize))
            {
                return false;
            }

            if (stats.Duration >= Database.Configuration.Etl.ExtractAndTransformTimeout.AsTimeSpan)
            {
                var reason = $"Stopping the batch after {stats.Duration} due to extract and transform processing timeout";

                if (Logger.IsDebugEnabled)
                    Logger.Debug($"[{Name}] {reason}");

                stats.RecordBatchTransformationCompleteReason(reason);

                return false;
            }

            if (_lowMemoryFlag.IsRaised() && batchSize >= MinBatchSize)
            {
                var reason = $"The batch was stopped after processing {batchSize:#,#;;0} items because of low memory";

                if (Logger.IsDebugEnabled)
                    Logger.Debug($"[{Name}] {reason}");

                stats.RecordBatchTransformationCompleteReason(reason);
                return false;
            }

            var totalAllocated = new Size(_threadAllocations.TotalAllocated + ctx.Transaction.InnerTransaction.LowLevelTransaction.AdditionalMemoryUsageSize.GetValue(SizeUnit.Bytes), SizeUnit.Bytes);
            _threadAllocations.CurrentlyAllocatedForProcessing = totalAllocated.GetValue(SizeUnit.Bytes);

            stats.RecordCurrentlyAllocated(totalAllocated.GetValue(SizeUnit.Bytes) + GC.GetAllocatedBytesForCurrentThread());

            if (totalAllocated > _currentMaximumAllowedMemory)
            {
                if (MemoryUsageGuard.TryIncreasingMemoryUsageForThread(_threadAllocations, ref _currentMaximumAllowedMemory,
                        totalAllocated,
                        Database.DocumentsStorage.Environment.Options.RunningOn32Bits, Database.ServerStore.Server.MetricCacher, Logger, out var memoryUsage) == false)
                {
                    var reason = $"Stopping the batch because cannot budget additional memory. Current budget: {totalAllocated}.";
                    if (memoryUsage != null)
                    {
                        reason += " Current memory usage: " +
                                   $"{nameof(memoryUsage.WorkingSet)} = {memoryUsage.WorkingSet}," +
                                   $"{nameof(memoryUsage.PrivateMemory)} = {memoryUsage.PrivateMemory}";
                    }

                    if (Logger.IsDebugEnabled)
                        Logger.Debug($"[{Name}] {reason}");

                    stats.RecordBatchTransformationCompleteReason(reason);

                    ctx.DoNotReuse = true;

                    return false;
                }
            }

            var maxBatchSize = Database.Configuration.Etl.MaxBatchSize;

            if (maxBatchSize != null && stats.BatchSize >= maxBatchSize)
            {
                var reason = $"Stopping the batch because maximum batch size limit was reached ({stats.BatchSize})";

                if (Logger.IsDebugEnabled)
                    Logger.Debug($"[{Name}] {reason}");

                stats.RecordBatchTransformationCompleteReason(reason);

                return false;
            }

            return true;
        }

        protected virtual bool ExtractionLimitReached(DocumentsOperationContext ctx, TStatsScope stats, TExtracted currentItem, int batchSize)
        {
            if (stats.NumberOfExtractedItems[EtlItemType.Document] >= Database.Configuration.Etl.MaxNumberOfExtractedDocuments ||
                stats.NumberOfExtractedItems.Sum(x => x.Value) >= Database.Configuration.Etl.MaxNumberOfExtractedItems)
            {
                var reason = $"Stopping the batch because it has already processed max number of items ({string.Join(',', stats.NumberOfExtractedItems.Select(x => $"{x.Key} - {x.Value:#,#;;0}"))})";

                if (Logger.IsDebugEnabled)
                    Logger.Debug($"[{Name}] {reason}");

                stats.RecordBatchTransformationCompleteReason(reason);

                return true;
            }

            return false;
        }

        protected void UpdateMetrics(DateTime startTime, TStatsScope stats)
        {
            var batchSize = stats.NumberOfExtractedItems.Sum(x => x.Value);

            Metrics.BatchSizeMeter.MarkSingleThreaded(batchSize);
            Metrics.UpdateProcessedPerSecondRate(batchSize, stats.Duration);
        }

        public override void Reset()
        {
            Statistics.Reset();

            if (_longRunningWork == null)
                return;

            _waitForChanges.Set();
        }

        public override void NotifyAboutWork(DatabaseChange change)
        {
            bool shouldNotify = change switch
            {
                DocumentChange documentChange => Transformation.ApplyToAllDocuments || _collections.Contains(documentChange.CollectionName),
                CounterChange _ => ShouldTrackCounters(),
                TimeSeriesChange _ => ShouldTrackTimeSeries(),
                _ => throw new InvalidOperationException($"Notify about {change.GetType()} is not supported")
            };
            if (shouldNotify)
                _waitForChanges.Set();
        }

        public override void Start(string reason)
        {
            if (_longRunningWork != null)
                return;

            if (Transformation.Disabled || Configuration.Disabled || Database.DisableOngoingTasks)
                return;

            _cts = CancellationTokenSource.CreateLinkedTokenSource(Database.DatabaseShutdown);

            var threadName = $"{Tag} process: {Name}";
            _longRunningWork = PoolOfThreads.GlobalRavenThreadPool.LongRunning(x =>
            {
                try
                {
                    // This has lower priority than request processing, so we let the OS
                    // schedule this appropriately
                    ThreadHelper.TrySetThreadPriority(ThreadPriority.BelowNormal, threadName, Logger);
                    NativeMemory.EnsureRegistered();
                    Run();
                }
                catch (Exception e)
                {
                    if (Logger.IsErrorEnabled)
                        Logger.Error($"Failed to run ETL {Name}", e);
                }
            }, null, ThreadNames.ForEtlProcess(threadName, Tag, Name));

            if (Logger.IsInfoEnabled)
                Logger.Info($"Starting {Tag} process: '{Name}'. Reason: {reason}");

        }

        public override void Stop(string reason)
        {
            if (_longRunningWork == null)
                return;

            string msg = $"Stopping {Tag} process: '{Name}'. Reason: {reason}";

            if (Logger.IsInfoEnabled)
            {
                Logger.Info(msg);
            }

            if (_lastStats?.Completed == false)
            {
                ReportStopReasonToStats(msg);
            }

            _cts.SafeCancel(Logger, $"{nameof(EtlProcess)}: {Name}");

            var longRunningWork = _longRunningWork;

            if (longRunningWork != PoolOfThreads.LongRunningWork.Current) // prevent a deadlock
                longRunningWork.Join(int.MaxValue);

            _longRunningWork = null;

            OnProcessStopped();
        }

        protected virtual void OnProcessStopped()
        {
        }

        private void ReportStopReasonToStats(string msg)
        {
            try
            {
                var agg = (EtlStatsAggregator<TStatsScope, TEtlPerformanceOperation>)_lastStats;
                var stats = (TStatsScope)agg.StatsScope;
                stats.RecordBatchStopReason(msg);
            }
            catch
            {
                // ignore
            }
        }

        protected abstract TStatsScope CreateScope(EtlRunStats stats);

        protected virtual void WaitBeforeFirstRun()
        {
        }

        public void Run()
        {
            try
            {
                WaitBeforeFirstRun();
            }
            catch (Exception e) when (e is OperationCanceledException or ObjectDisposedException)
            {
                return;
            }

            var runStart = Database.Time.GetUtcNow();

            var cancellationAndForceRetryHandles = new[] { CancellationToken.WaitHandle, ForceBatchRetryEvent.WaitHandle };
            var cancellationForceRetryAndWaitForChangesHandles = new[] { CancellationToken.WaitHandle, ForceBatchRetryEvent.WaitHandle, _waitForChanges.WaitHandle };

            while (true)
            {
                try
                {
                    if (CancellationToken.IsCancellationRequested)
                        return;
                }
                catch (ObjectDisposedException)
                {
                    return;
                }

                try
                {
                    _waitForChanges.Reset();

                    var startTime = Database.Time.GetUtcNow();

                    var didWork = false;

                    var batchLoaded = false;

                    var state = LastProcessState = GetProcessState(Database, Configuration.Name, Transformation.Name);

                    var startEtag = state.GetLastProcessedEtag(Database.DbBase64Id, _serverStore.NodeTag);

                    using (Statistics.NewBatch())
                    using (Database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext context))
                    {
                        var statsAggregator = new EtlStatsAggregator<TStatsScope, TEtlPerformanceOperation>(Interlocked.Increment(ref _statsId), CreateScope, _lastStats, StatsAggregatorTag);
                        _lastStats = statsAggregator;

                        AddPerformanceStats(statsAggregator);

                        using (var stats = statsAggregator.CreateScope())
                        {
                            try
                            {
                                EnsureThreadAllocationStats();

                                using (context.OpenReadTransaction())
                                using (var scope = new DisposableScope())
                                using (var merged = new ExtractedItemsEnumerator<TExtracted, TStatsScope, TEtlPerformanceOperation>(stats))
                                {
                                    var nextEtag = startEtag + 1;

                                    Extract(context, merged, nextEtag, EtlItemType.Document, stats, scope);

                                    if (ShouldTrackCounters())
                                        Extract(context, merged, nextEtag, EtlItemType.CounterGroup, stats, scope);

                                    if (ShouldTrackTimeSeries())
                                        Extract(context, merged, nextEtag, EtlItemType.TimeSeries, stats, scope);

                                    var transformations = Transform(merged, context, stats, state);

                                    var noFailures = Load(transformations, context, stats);

                                    batchLoaded = noFailures;

                                    var lastLoadedOrFilteredInBatch = Math.Max(stats.LastLoadedEtag, stats.LastFilteredOutEtags.Values.Max());
                                    var lastProcessedInBatch = Math.Max(lastLoadedOrFilteredInBatch, stats.LastTransformationErrorEtag);

                                    if (lastProcessedInBatch > startEtag && noFailures)
                                    {
                                        didWork = true;

                                        Statistics.LastProcessedEtag = lastProcessedInBatch;
                                        Statistics.LastChangeVector = stats.ChangeVector;

                                        if (lastLoadedOrFilteredInBatch > startEtag)
                                            RecordSuccessfulBatch(stats);

                                        UpdateMetrics(startTime, stats);

                                        if (Logger.IsDebugEnabled)
                                            LogSuccessfulBatchInfo(stats);
                                    }
                                    
                                    if (Statistics.InMemoryItemErrorsCount > 0)
                                        Database.TaskErrorsStorage.StoreItemErrors(TaskCategory, Name, Statistics.ReadInMemoryItemErrors());
                                }
                            }
                            catch (OperationCanceledException)
                            {
                                return;
                            }
                            catch (Exception e)
                            {
                                var message = $"{Tag} Exception in ETL process '{Name}'";
                                var messageWithException = $"{message}: {e}";

                                if (Logger.IsWarnEnabled)
                                    Logger.Warn(message, e);
                                
                                RecordUnknownError(messageWithException);

                                stats.RecordBatchStopReason(messageWithException);
                            }
                        }

                        statsAggregator.Complete();
                    }

                    Statistics.OnBatchCompletion();
                    Statistics.BatchStopReason = Database.TaskErrorsStorage.ReadLatestProcessErrorOfTask(TaskCategory, Name)?.ToTaskProcessError();

                    if (didWork)
                    {
                        DateTime? lastUpdateStateErrorTime = null;
                        while (true)
                        {
                            try
                            {
                                UpdateEtlProcessState(state);
                                break;
                            }
                            catch (Exception e)
                            {
                                if (CancellationToken.IsCancellationRequested)
                                    return;

                                if (Logger.IsWarnEnabled)
                                    Logger.Warn($"{Tag} Failed to update state of ETL process '{Name}'", e);

                                EnterFallbackMode(e, lastUpdateStateErrorTime);
                                lastUpdateStateErrorTime = Database.Time.GetUtcNow();

                                RecordLoadError(e.ToString(), TaskErrorStep.Persistence, count: 0);

                                const int cancellationIndex = 0;
                                var signaledIndex = WaitHandle.WaitAny(cancellationAndForceRetryHandles, FallbackTime ?? TimeSpan.Zero);
                                if (signaledIndex == cancellationIndex)
                                    return;

                                ForceBatchRetryEvent.Reset();
                                FallbackTime = null;
                            }
                        }

                        Database.EtlLoader.OnBatchCompleted(ConfigurationName, TransformationName, Statistics);

                        Database.ForTestingPurposes?.OnEtlBatchCompleted?.Invoke(this);

                        continue;
                    }
                    try
                    {
                        AfterAllBatchesCompleted(runStart, batchLoaded);

                        PauseIfCpuCreditsBalanceIsTooLow();

                        if (FallbackTime is not {} fallbackTime)
                        {
                            _waitForChanges.Wait(CancellationToken);
                        }
                        else
                        {
                            var sp = Stopwatch.StartNew();

                            const int cancellationHandleIndex = 0;
                            const int forceBatchRetryHandleIndex = 1;
                            var signaledIndex = WaitHandle.WaitAny(cancellationForceRetryAndWaitForChangesHandles, fallbackTime);

                            if (signaledIndex == cancellationHandleIndex)
                                return;

                            if (signaledIndex == forceBatchRetryHandleIndex)
                            {
                                // ForceBatchRetry() was called - skip the remaining wait and retry immediately
                                ForceBatchRetryEvent.Reset();
                            }
                            else
                            {
                                // we are in the fallback mode but got new docs to process (or timeout expired)
                                // let's wait full time and retry the process then,
                                // unless ForceBatchRetry() clears FallbackTime - in that case skip the remaining wait

                                if (FallbackTime != null)
                                {
                                    var timeLeftToWait = fallbackTime - sp.Elapsed;

                                    if (timeLeftToWait > TimeSpan.Zero)
                                    {
                                        var remainingSignaledIndex = WaitHandle.WaitAny(cancellationAndForceRetryHandles, timeLeftToWait);
                                        if (remainingSignaledIndex == cancellationHandleIndex)
                                            return;

                                        ForceBatchRetryEvent.Reset();
                                    }
                                }
                            }

                            FallbackTime = null;
                        }

                        runStart = Database.Time.GetUtcNow();
                    }
                    catch (ObjectDisposedException)
                    {
                        return;
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }
                }
                catch (ObjectDisposedException)
                {
                    return;
                }
                catch (OperationCanceledException)
                {
                    return;
                }
                catch (Exception e)
                {
                    var msg = $"Unexpected error in {Tag} process: '{Name}'";
                    var messageWithException = $"{msg}: {e}";
                    
                    if (Logger.IsErrorEnabled)
                    {
                        Logger.Error(msg, e);
                    }
                    
                    RecordUnknownError(messageWithException);

                    ReportStopReasonToStats(messageWithException);
                }
                finally
                {
                    _threadAllocations.CurrentlyAllocatedForProcessing = 0;
                    _currentMaximumAllowedMemory = new Size(32, SizeUnit.Megabytes);
                }
            }
        }

        protected virtual string StatsAggregatorTag => "ETL";

        private void RecordSuccessfulBatch(TStatsScope stats)
        {
            const string message = "Successfully finished loading all batch items";
            stats.RecordBatchStopReason(message);
            
            Statistics.LastSuccessfulBatchTime = Database.Time.GetUtcNow();
        }

        protected void UpdateEtlProcessState(EtlProcessState state, DateTime? lastBatchTime = null)
        {
            lastBatchTime ??= GetProcessState(Database, Configuration.Name, Transformation.Name).LastBatchTime;
            var command = new UpdateEtlProcessStateCommand(Database.Name, Configuration.Name, Transformation.Name, Statistics.LastProcessedEtag,
                ChangeVectorUtils.MergeVectors(Statistics.LastChangeVector, state.ChangeVector), _serverStore.NodeTag,
                _serverStore.LicenseManager.HasHighlyAvailableTasks(), Database.DbBase64Id, RaftIdGenerator.NewId(), state.SkippedTimeSeriesDocs, lastBatchTime);

            var sendToLeaderTask = _serverStore.SendToLeaderAsync(command);

            sendToLeaderTask.Wait(CancellationToken);
            var (etag, _) = sendToLeaderTask.Result;

            Database.RachisLogIndexNotifications.WaitForIndexNotification(etag, _serverStore.Engine.OperationTimeout).Wait(CancellationToken);
        }

        private void PauseIfCpuCreditsBalanceIsTooLow()
        {
            AlertRaised alert = null;
            int numberOfTimesSlept = 0;
            while (_serverStore.Server.CpuCreditsBalance.BackgroundTasksAlertRaised.IsRaised() &&
                Database.DatabaseShutdown.IsCancellationRequested == false)
            {
                // give us a bit more than a measuring cycle to gain more CPU credits
                Thread.Sleep(1250);
                if (alert == null && numberOfTimesSlept++ > 5)
                {
                    alert = AlertRaised.Create(
                       Database.Name,
                       Tag,
                       "Etl process paused because the CPU credits balance is almost completely used, will be resumed when there are enough CPU credits to use.",
                       AlertReason.Throttling_CpuCreditsBalance,
                       NotificationSeverity.Warning,
                       key: Name);
                    Database.NotificationCenter.Add(alert);
                }
            }
            if (alert != null)
            {
                Database.NotificationCenter.Dismiss(alert.Id);
            }
        }

        protected abstract bool ShouldFilterOutHiLoDocument();

        protected virtual void AfterAllBatchesCompleted(DateTime lastBatchTime, bool lastBatchLoaded)
        {
        }

        private static bool AlreadyLoadedByDifferentNode(ExtractedItem item, EtlProcessState state)
        {
            var conflictStatus = ChangeVectorUtils.GetConflictStatus(
                remoteAsString: item.ChangeVector,
                localAsString: state.ChangeVector);

            return conflictStatus == ConflictStatus.AlreadyMerged;
        }

        protected void EnsureThreadAllocationStats()
        {
            _threadAllocations = NativeMemory.CurrentThreadStats;
        }

        private void AddPerformanceStats(IEtlStatsAggregator stats)
        {
            _lastEtlStats.Enqueue(stats);

            while (_lastEtlStats.Count > 25)
                _lastEtlStats.TryDequeue(out stats);
        }

        public override EtlPerformanceStats[] GetPerformanceStats()
        {
            var lastStats = _lastStats;

            return _lastEtlStats
                .Select(x => x == lastStats ? x.ToPerformanceLiveStatsWithDetails() : x.ToPerformanceStats())
                .ToArray();
        }

        public override IEtlStatsAggregator GetLatestPerformanceStats()
        {
            return _lastStats;
        }

        private void LogSuccessfulBatchInfo(AbstractEtlStatsScope<TStatsScope, TEtlPerformanceOperation> stats)
        {
            var message = new StringBuilder();

            message.Append(
                $"{Tag} process '{Name}' processed the following number of items: ");

            foreach (var extracted in stats.NumberOfExtractedItems)
            {
                if (extracted.Value > 0)
                    message.Append($"{extracted.Key} - {extracted.Value} items, last transformed etag: {stats.LastTransformedEtags[extracted.Key]}");

                if (stats.LastFilteredOutEtags[extracted.Key] > 0)
                    message.Append($", last filtered etag: {stats.LastFilteredOutEtags[extracted.Key]}");
            }

            message.Append($" in {stats.Duration} (last loaded etag: {stats.LastLoadedEtag})");

            if (stats.BatchTransformationCompleteReason != null)
                message.Append($" Batch Transformation completion reason: {stats.BatchTransformationCompleteReason}");

            if (stats.BatchStopReason != null)
                message.Append($" Batch stop reason: {stats.BatchStopReason}");

            Logger.Debug(message.ToString());
        }

        public override OngoingTaskConnectionStatus GetConnectionStatus()
        {
            if (Configuration.Disabled || _cts.IsCancellationRequested)
                return OngoingTaskConnectionStatus.NotActive;

            if (FallbackTime != null)
                return OngoingTaskConnectionStatus.Reconnect;

            if (Statistics.WasLatestLoadSuccessful || Statistics.LoadErrors == 0)
                return OngoingTaskConnectionStatus.Active;

            return OngoingTaskConnectionStatus.NotActive;
        }

        internal void RecordLoadError(string error, TaskErrorStep step, int count)
        {
            var now = SystemTime.UtcNow;

            var taskError = new TaskProcessError()
            {
                CreatedAt = now,
                TaskName = Name,
                AffectedDocumentsCount = count,
                Step = step,
                Error = error
            };

            Database.TaskErrorsStorage.StoreProcessError(TaskCategory, taskError);

            Statistics.RecordProcessLoadError(count);
        }
        
        internal void RecordConfigurationError(string error)
        {
            var now = SystemTime.UtcNow;

            var taskError = new TaskProcessError()
            {
                CreatedAt = now,
                TaskName = Name,
                AffectedDocumentsCount = 0,
                Step = TaskErrorStep.Configuration,
                Error = error
            };

            Database.TaskErrorsStorage.StoreProcessError(TaskCategory, taskError);
        }

        internal void RecordUnknownError(string error)
        {
            var now = SystemTime.UtcNow;

            var taskError = new TaskProcessError()
            {
                CreatedAt = now,
                TaskName = Name,
                AffectedDocumentsCount = 0,
                Step = TaskErrorStep.Unknown,
                Error = error
            };

            Database.TaskErrorsStorage.StoreProcessError(TaskCategory, taskError);
        }

        public static TestEtlScriptResult TestScript<TC, TCS>(
                TestEtlScript<TC, TCS> testScript,
                DocumentDatabase database,
                ServerStore serverStore,
                DocumentsOperationContext context)
            where TC : EtlConfiguration<TCS>
            where TCS : ConnectionString
        {
            TCS connection = null;

            var relationalTestScript = testScript as TestRelationalDatabaseEtlScript<TCS, TC>;
            var connectionStringRequiredForTesting = relationalTestScript != null || typeof(TC) == typeof(GenAiConfiguration) || typeof(TC) == typeof(EmbeddingsGenerationConfiguration);

            if (connectionStringRequiredForTesting)
            {
                // we need to have connection string when testing SQL ETL because we need to have the factory name
                // and if PerformRolledBackTransaction = true is specified then we need make a connection to SQL

                List<string> csErrors = [];

                if (testScript.Configuration.Connection != null)
                {
                    if (testScript.Configuration.Connection.Validate(csErrors) == false)
                        throw new InvalidOperationException($"Invalid connection string due to {string.Join(";", csErrors)}");

                    connection = testScript.Configuration.Connection as TCS;
                }
                else
                {
                    if (typeof(TCS) == typeof(SqlConnectionString))
                    {
                        Dictionary<string, SqlConnectionString> connectionStrings;
                        using (serverStore.ContextPool.AllocateOperationContext(out TransactionOperationContext ctx))
                        using (ctx.OpenReadTransaction())
                        using (var rawRecord = serverStore.Cluster.ReadRawDatabaseRecord(ctx, database.Name))
                        {
                            connectionStrings = rawRecord.SqlConnectionStrings;
                            if (connectionStrings == null)
                                throw new InvalidOperationException($"{nameof(DatabaseRecord.SqlConnectionStrings)} was not found in the database record");
                        }
    
                        if (connectionStrings.TryGetValue(testScript.Configuration.ConnectionStringName, out var sqlConnection) == false)
                        {
                            throw new InvalidOperationException(
                                $"Connection string named '{testScript.Configuration.ConnectionStringName}' was not found in the database record");
                        }
    
                        if (sqlConnection.Validate(csErrors) == false)
                            throw new InvalidOperationException(
                                $"Invalid '{testScript.Configuration.ConnectionStringName}' connection string due to {string.Join(";", csErrors)}");
    
                        connection = sqlConnection as TCS;
                    }
                    else if (typeof(TCS) == typeof(SnowflakeConnectionString))
                    {
                        Dictionary<string, SnowflakeConnectionString> connectionStrings;
                        using (serverStore.ContextPool.AllocateOperationContext(out TransactionOperationContext ctx))
                        using (ctx.OpenReadTransaction())
                        using (var rawRecord = serverStore.Cluster.ReadRawDatabaseRecord(ctx, database.Name))
                        {
                            connectionStrings = rawRecord.SnowflakeConnectionStrings;
                            if (connectionStrings == null)
                                throw new InvalidOperationException($"{nameof(DatabaseRecord.SnowflakeConnectionStrings)} was not found in the database record");
                        }
    
                        if (connectionStrings.TryGetValue(testScript.Configuration.ConnectionStringName, out var snowflakeConnection) == false)
                        {
                            throw new InvalidOperationException(
                                $"Connection string named '{testScript.Configuration.ConnectionStringName}' was not found in the database record");
                        }
    
                        if (snowflakeConnection.Validate(csErrors) == false)
                            throw new InvalidOperationException(
                                $"Invalid '{testScript.Configuration.ConnectionStringName}' connection string due to {string.Join(";", csErrors)}");
    
                        connection = snowflakeConnection as TCS;
                    }
                    else if (typeof(TCS) == typeof(AiConnectionString))
                    {
                        Dictionary<string, AiConnectionString> connectionStrings;
                        using (serverStore.ContextPool.AllocateOperationContext(out TransactionOperationContext ctx))
                        using (ctx.OpenReadTransaction())
                        using (var rawRecord = serverStore.Cluster.ReadRawDatabaseRecord(ctx, database.Name))
                        {
                            connectionStrings = rawRecord.AiConnectionStrings;
                            if (connectionStrings == null)
                                throw new InvalidOperationException($"{nameof(DatabaseRecord.AiConnectionStrings)} was not found in the database record");
                        }

                        if (connectionStrings.TryGetValue(testScript.Configuration.ConnectionStringName, out var aiConnection) == false)
                        {
                            throw new InvalidOperationException(
                                $"Connection string named '{testScript.Configuration.ConnectionStringName}' was not found in the database record");
                        }

                        if (aiConnection.Validate(csErrors) == false)
                            throw new InvalidOperationException(
                                $"Invalid '{testScript.Configuration.ConnectionStringName}' connection string due to {string.Join(";", csErrors)}");

                        connection = aiConnection as TCS;
                    }
                    else
                    {
                        throw new InvalidOperationException($"Unexpected connection string type {typeof(TCS)}");
                    }
                }
            }

            testScript.Configuration.Initialize(connection);

            testScript.Configuration.TestMode = true;
            
            if (testScript.Configuration.Validate(out List<string> errors, validateIdentifier: false) == false)
            {
                throw new InvalidOperationException($"Invalid ETL configuration for '{testScript.Configuration.Name}'. " +
                                                    $"Reason{(errors.Count > 1 ? "s" : string.Empty)}: {string.Join(";", errors)}.");
            }

            if (testScript.Configuration.Transforms.Count != 1)
            {
                throw new InvalidOperationException($"Invalid number of transformations. You have provided {testScript.Configuration.Transforms.Count} " +
                                                    "while ETL test expects to get exactly 1 transformation script");
            }

            List<string> debugOutput;
            if (testScript.Configuration.EtlType == EtlType.GenAi)
            {
                var testGenAiScript = testScript as TestGenAiScript;
                var aiGenConfiguration = testGenAiScript?.Configuration;
                using (var genAiTask = new GenAiTask(testScript.Configuration.Transforms[0], aiGenConfiguration, database, database.ServerStore))
                using (genAiTask.EnterTestMode(out debugOutput))
                {
                    genAiTask.EnsureThreadAllocationStats();
                    var result = genAiTask.RunTest(testGenAiScript, context);
                    result.DebugOutput = debugOutput;
                    return result;
                }
            }

            using var tx = testScript.IsDelete
                ? context.OpenWriteTransaction()
                : context.OpenReadTransaction(); // we open write tx to test deletion but we won't commit it

            var document = database.DocumentsStorage.Get(context, testScript.DocumentId);
            if (document == null)
                throw new InvalidOperationException($"Document {testScript.DocumentId} does not exist");

            var docCollection = database.DocumentsStorage.ExtractCollectionName(context, document.Data).Name;

            if (testScript.Configuration.Transforms[0].ApplyToAllDocuments == false &&
                testScript.Configuration.Transforms[0].Collections.Contains(docCollection, StringComparer.OrdinalIgnoreCase) == false)
            {
                throw new InvalidOperationException($"Document '{document.Id}' belongs to {docCollection} collection " +
                                                    $"while tested ETL script works on the following collections: {string.Join(", ", testScript.Configuration.Transforms[0].Collections)}");
            }

            if (testScript.Configuration.Transforms[0].ApplyToAllDocuments)
            {
                // when ETL script has ApplyToAllDocuments then it extracts docs without
                // providing collection name to ExtractedItem
                // it is retrieved from metadata then
                // let's do the same to ensure we have the same behavior in test mode

                docCollection = null;
            }

            Tombstone tombstone = null;

            if (testScript.IsDelete)
            {
                var deleteResult = database.DocumentsStorage.Delete(context, testScript.DocumentId, null);

                tombstone = database.DocumentsStorage.GetTombstoneByEtag(context, deleteResult.Value.Etag);
            }

            switch (testScript.Configuration.EtlType)
            {
                case EtlType.Sql:
                    using (var sqlEtl = new SqlEtl(testScript.Configuration.Transforms[0], testScript.Configuration as SqlEtlConfiguration, database,
                        database.ServerStore))
                    using (sqlEtl.EnterTestMode(out debugOutput))
                    {
                        sqlEtl.EnsureThreadAllocationStats();

                        var sqlItem = testScript.IsDelete ? new RelationalDatabaseItem(tombstone, docCollection) : new RelationalDatabaseItem(document, docCollection);

                        var transformed = sqlEtl.Transform(new[] { sqlItem }, context, new EtlStatsScope(new EtlRunStats()),
                            new EtlProcessState());

                        Debug.Assert(relationalTestScript != null);

                        var result = sqlEtl.RunTest(context, transformed, relationalTestScript.PerformRolledBackTransaction);
                        result.DebugOutput = debugOutput;
                        return result;
                    }
                case EtlType.Raven:
                    using (var ravenEtl = new RavenEtl(testScript.Configuration.Transforms[0], testScript.Configuration as RavenEtlConfiguration, database,
                        database.ServerStore))
                    using (ravenEtl.EnterTestMode(out debugOutput))
                    {
                        ravenEtl.EnsureThreadAllocationStats();

                        var ravenEtlItem = testScript.IsDelete
                            ? new RavenEtlItem(tombstone, docCollection, EtlItemType.Document)
                            : new RavenEtlItem(document, docCollection);

                        var results = ravenEtl.Transform(new[] { ravenEtlItem }, context, new EtlStatsScope(new EtlRunStats()),
                            new EtlProcessState { SkippedTimeSeriesDocs = new HashSet<string> { testScript.DocumentId } });

                            var etlItemErrors = ravenEtl.Statistics.ReadInMemoryItemErrors();
                            
                            return new RavenEtlTestScriptResult
                            {
                                TransformationErrors = etlItemErrors.Where(x => x.Step == TaskErrorStep.Transformation).ToList(),
                                Commands = results.ToList(),
                                DebugOutput = debugOutput
                            };
                    }
                case EtlType.Olap:
                    var olapTestScriptConfiguration = testScript.Configuration as OlapEtlConfiguration;

                    if (olapTestScriptConfiguration == null)
                        throw new InvalidOperationException(
                            $"Configuration must be of type '{nameof(OlapEtlConfiguration)}' while it got {testScript.Configuration?.GetType()}");

                    olapTestScriptConfiguration.Connection = new OlapConnectionString();

                    using (var olapElt = new OlapEtl(testScript.Configuration.Transforms[0], olapTestScriptConfiguration, database, database.ServerStore))
                    using (olapElt.EnterTestMode(out debugOutput))
                    {
                        olapElt.EnsureThreadAllocationStats();

                        if (testScript.IsDelete)
                            throw new InvalidOperationException("OLAP ETL doesn't deal with deletions. It's append only process");

                        var olapEtlItem = new ToOlapItem(document, docCollection);

                        var results = olapElt.Transform(new[] { olapEtlItem }, context, new OlapEtlStatsScope(new EtlRunStats()),
                            new EtlProcessState { SkippedTimeSeriesDocs = new HashSet<string> { testScript.DocumentId } });

                        var itemsByPartition = new List<OlapEtlTestScriptResult.PartitionItems>();

                        foreach (OlapTransformedItems olapItem in results)
                        {
                            switch (olapItem)
                            {
                                case ParquetTransformedItems parquetItem:

                                    parquetItem.AddMandatoryFields();

                                    var partitionItems = new OlapEtlTestScriptResult.PartitionItems();

                                    partitionItems.Key = parquetItem.Key;

                                    foreach (var columnData in parquetItem.RowGroup.Data)
                                    {
                                        if (parquetItem.Fields.TryGetValue(columnData.Key, out var field) == false)
                                            continue;

                                        partitionItems.Columns.Add(new OlapEtlTestScriptResult.PartitionColumn
                                        {
                                            Name = field.Name,
                                            Type = field.ClrType.Name,
                                            Values = columnData.Value
                                        });
                                    }

                                    itemsByPartition.Add(partitionItems);

                                    break;
                                default:
                                    throw new NotSupportedException("Unknown transform type: " + olapItem.GetType());
                            }
                        }
                            
                        var etlItemErrors = olapElt.Statistics.ReadInMemoryItemErrors();

                        return new OlapEtlTestScriptResult
                        {
                            TransformationErrors = etlItemErrors.Where(x => x.Step == TaskErrorStep.Transformation).ToList(),
                            ItemsByPartition = itemsByPartition,
                            DebugOutput = debugOutput
                        };
                    }
                case EtlType.ElasticSearch:
                    using (var elasticSearchEtl = new ElasticSearchEtl(testScript.Configuration.Transforms[0], testScript.Configuration as ElasticSearchEtlConfiguration, database, database.ServerStore))
                    using (elasticSearchEtl.EnterTestMode(out debugOutput))
                    {
                        elasticSearchEtl.EnsureThreadAllocationStats();

                        var elasticSearchItem = testScript.IsDelete ? new ElasticSearchItem(tombstone, docCollection) : new ElasticSearchItem(document, docCollection);

                        var results = elasticSearchEtl.Transform(new[] { elasticSearchItem }, context, new EtlStatsScope(new EtlRunStats()),
                            new EtlProcessState());

                        var result = elasticSearchEtl.RunTest(results, context);
                        result.DebugOutput = debugOutput;
                        return result;
                    }
                case EtlType.Queue:
                    using (var queueEtl = QueueEtl<QueueItem>.CreateInstance(testScript.Configuration.Transforms[0], testScript.Configuration as QueueEtlConfiguration, database,
                               database.ServerStore))
                    {
                        switch (queueEtl)
                        {
                            case KafkaEtl kafkaEtl:
                                using (kafkaEtl.EnterTestMode(out debugOutput))
                                {
                                    kafkaEtl.EnsureThreadAllocationStats();

                                    var queueItem = new QueueItem(document, docCollection);

                                    var results = kafkaEtl.Transform(new[] { queueItem }, context, new EtlStatsScope(new EtlRunStats()),
                                        new EtlProcessState());

                                    var result = kafkaEtl.RunTest(results, context);
                                    result.DebugOutput = debugOutput;
                                    return result;
                                }
                            case RabbitMqEtl rabbitMqEtl:
                                using (rabbitMqEtl.EnterTestMode(out debugOutput))
                                {
                                    rabbitMqEtl.EnsureThreadAllocationStats();

                                    var queueItem = new QueueItem(document, docCollection);

                                    var results = rabbitMqEtl.Transform(new[] { queueItem }, context, new EtlStatsScope(new EtlRunStats()),
                                        new EtlProcessState());

                                    var result = rabbitMqEtl.RunTest(results, context);
                                    result.DebugOutput = debugOutput;
                                    return result;
                                }
                            case AzureQueueStorageEtl azureQueueStorageEtl:
                                using (azureQueueStorageEtl.EnterTestMode(out debugOutput))
                                {
                                    azureQueueStorageEtl.EnsureThreadAllocationStats();

                                    var queueItem = new QueueItem(document, docCollection);

                                    var results = azureQueueStorageEtl.Transform(new[] { queueItem }, context, new EtlStatsScope(new EtlRunStats()),
                                        new EtlProcessState());

                                    var result = azureQueueStorageEtl.RunTest(results, context);
                                    result.DebugOutput = debugOutput;

                                        return result;
                                }
                            case AmazonSqsEtl amazonSqsEtl:
                                using (amazonSqsEtl.EnterTestMode(out debugOutput))
                                {
                                    amazonSqsEtl.EnsureThreadAllocationStats();

                                    var queueItem = new QueueItem(document, docCollection);

                                    var results = amazonSqsEtl.Transform(new[] { queueItem }, context,
                                        new EtlStatsScope(new EtlRunStats()),
                                        new EtlProcessState());

                                    var result = amazonSqsEtl.RunTest(results, context);
                                    result.DebugOutput = debugOutput;

                                    return result;
                                }
                            default:
                                throw new NotSupportedException($"Unknown Queue ETL type in script test: {queueEtl.GetType().FullName}");
                            }
                    }
                        
                case EtlType.Snowflake:
                    using (var snowflakeEtl = new SnowflakeEtl(testScript.Configuration.Transforms[0], testScript.Configuration as SnowflakeEtlConfiguration, database,
                        database.ServerStore))
                    using (snowflakeEtl.EnterTestMode(out debugOutput))
                    {
                        snowflakeEtl.EnsureThreadAllocationStats();

                        var snowflakeItem = testScript.IsDelete ? new RelationalDatabaseItem(tombstone, docCollection) : new RelationalDatabaseItem(document, docCollection);

                        var transformed = snowflakeEtl.Transform(new[] { snowflakeItem }, context, new EtlStatsScope(new EtlRunStats()),
                            new EtlProcessState());

                        Debug.Assert(relationalTestScript != null);

                        var result = snowflakeEtl.RunTest(context, transformed, relationalTestScript.PerformRolledBackTransaction);
                        result.DebugOutput = debugOutput;
                        return result;
                    }
                    
                case EtlType.EmbeddingsGeneration:
                    using (var embeddingsGenerationTask = new EmbeddingsGenerationTask(testScript.Configuration.Transforms[0], testScript.Configuration as EmbeddingsGenerationConfiguration, database, database.ServerStore))
                    using (embeddingsGenerationTask.EnterTestMode(out debugOutput))
                    {
                        embeddingsGenerationTask.EnsureThreadAllocationStats();
                        
                        var embeddingsGenerationItem = new EmbeddingsGenerationItem(document, docCollection);
                        var results = embeddingsGenerationTask.Transform([embeddingsGenerationItem], context, new EmbeddingsGenerationStatsScope(new EtlRunStats()), new EtlProcessState());

                        var result  = embeddingsGenerationTask.RunTest(results, context);
                        result.DebugOutput = debugOutput;
                        return result;
                    }
                default:
                        throw new NotSupportedException($"Unknown ETL type in script test: {testScript.Configuration.EtlType}");
                }
        }

        private IDisposable EnterTestMode(out List<string> debugOutput)
        {
            _testMode = new TestMode();
            var disableAlerts = Statistics.PreventFromAddingAlertsToNotificationCenter();

            debugOutput = _testMode.DebugOutput;

            return new DisposableAction(() =>
            {
                _testMode = null;
                disableAlerts.Dispose();
            });
        }

        public override EtlProcessProgress GetProgress(DocumentsOperationContext documentsContext)
        {
            var result = new EtlProcessProgress
            {
                TransformationName = TransformationName,
                Disabled = Transformation.Disabled || Configuration.Disabled,
                AverageProcessedPerSecond = Metrics.GetProcessedPerSecondRate() ?? 0.0
            };

            var collections = Transformation.ApplyToAllDocuments
                ? Database.DocumentsStorage.GetCollections(documentsContext).Select(x => x.Name).ToList()
                : Transformation.Collections;

            var lastProcessedEtag = LastProcessState.GetLastProcessedEtag(Database.DbBase64Id, Database.ServerStore.NodeTag);

            var overallDuration = Stopwatch.StartNew();
            foreach (var collection in collections)
            {
                result.NumberOfDocumentsToProcess += Database.DocumentsStorage.GetNumberOfDocumentsToProcess(documentsContext, collection, lastProcessedEtag, out var total, overallDuration);
                result.TotalNumberOfDocuments += total;

                result.NumberOfDocumentTombstonesToProcess += Database.DocumentsStorage.GetNumberOfTombstonesToProcess(documentsContext, collection, lastProcessedEtag, out total, overallDuration);
                result.TotalNumberOfDocumentTombstones += total;

                if (ShouldTrackCounters())
                {
                    result.NumberOfCounterGroupsToProcess += Database.DocumentsStorage.CountersStorage.GetNumberOfCounterGroupsToProcess(documentsContext, collection, lastProcessedEtag, out total, overallDuration);
                    result.TotalNumberOfCounterGroups += total;
                }

                if (ShouldTrackTimeSeries())
                {
                    result.NumberOfTimeSeriesSegmentsToProcess += Database.DocumentsStorage.TimeSeriesStorage.GetNumberOfTimeSeriesSegmentsToProcess(documentsContext, collection, lastProcessedEtag, out total, overallDuration);
                    result.TotalNumberOfTimeSeriesSegments += total;

                    result.NumberOfTimeSeriesDeletedRangesToProcess += Database.DocumentsStorage.TimeSeriesStorage.GetNumberOfTimeSeriesDeletedRangesToProcess(documentsContext, collection, lastProcessedEtag, out total, overallDuration);
                    result.TotalNumberOfTimeSeriesDeletedRanges += total;
                }
            }

            result.Completed = result.NumberOfDocumentsToProcess == 0
                               && result.NumberOfDocumentTombstonesToProcess == 0
                               && result.NumberOfCounterGroupsToProcess == 0
                               && result.NumberOfTimeSeriesSegmentsToProcess == 0
                               && result.NumberOfTimeSeriesDeletedRangesToProcess == 0;

            var performance = _lastStats?.ToPerformanceLiveStats();

            if (performance != null && performance.DurationInMs > 0 &&
                performance.SuccessfullyLoaded != false && FallbackTime != null)
            {
                var processedPerSecondInCurrentBatch = performance.NumberOfExtractedItems.Sum(x => x.Value) / (performance.DurationInMs / 1000);

                result.AverageProcessedPerSecond = (result.AverageProcessedPerSecond + processedPerSecondInCurrentBatch) / 2;

                if (result.NumberOfDocumentsToProcess > 0)
                    result.NumberOfDocumentsToProcess -= performance.NumberOfTransformedItems[EtlItemType.Document];

                if (result.NumberOfDocumentTombstonesToProcess > 0)
                    result.NumberOfDocumentTombstonesToProcess -= performance.NumberOfTransformedTombstones[EtlItemType.Document];

                if (result.NumberOfCounterGroupsToProcess > 0)
                    result.NumberOfCounterGroupsToProcess -= performance.NumberOfTransformedItems[EtlItemType.CounterGroup];

                if (result.NumberOfTimeSeriesSegmentsToProcess > 0)
                    result.NumberOfTimeSeriesSegmentsToProcess -= performance.NumberOfTransformedItems[EtlItemType.TimeSeries];

                if (result.NumberOfTimeSeriesDeletedRangesToProcess > 0)
                    result.NumberOfTimeSeriesDeletedRangesToProcess -= performance.NumberOfTransformedTombstones[EtlItemType.TimeSeries];

                result.Completed = result.NumberOfDocumentsToProcess == 0
                                   && result.NumberOfDocumentTombstonesToProcess == 0
                                   && result.NumberOfCounterGroupsToProcess == 0
                                   && result.NumberOfTimeSeriesSegmentsToProcess == 0
                                   && result.NumberOfTimeSeriesDeletedRangesToProcess == 0;

                if (result.Completed && performance.Completed == null)
                {
                    // note the above calculations of items to process subtract _transformed_ items in current batch, they aren't loaded yet
                    // in order to indicate that load phase is still in progress we're marking that it isn't completed yet

                    result.Completed = performance.SuccessfullyLoaded ?? false;
                }
            }

            return result;
        }

        public override void Dispose()
        {
            if (CancellationToken.IsCancellationRequested)
                return;

            var exceptionAggregator = new ExceptionAggregator(Logger, $"Could not dispose {GetType().Name}: '{Name}'");

            exceptionAggregator.Execute(() => Stop("Dispose"));

            exceptionAggregator.Execute(() => _cts.Dispose());
            exceptionAggregator.Execute(() => _waitForChanges.Dispose());
            exceptionAggregator.Execute(() => ForceBatchRetryEvent.Dispose());

            exceptionAggregator.ThrowIfNeeded();
        }

        private sealed class TestMode
        {
            public readonly List<string> DebugOutput = new List<string>();
        }

        public void LowMemory(LowMemorySeverity lowMemorySeverity)
        {
            _currentMaximumAllowedMemory = DefaultMaximumMemoryAllocation;
            _lowMemoryFlag.Raise();
        }

        public void LowMemoryOver()
        {
            _lowMemoryFlag.Lower();
        }
    }
}

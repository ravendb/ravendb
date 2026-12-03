using System;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Threading;
using System.Threading.Tasks;
using NCrontab.Advanced;
using Raven.Client.Documents.Changes;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.Counters;
using Raven.Client.Documents.Operations.ETL;
using Raven.Client.Documents.Operations.ETL.OLAP;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Client.Util;
using Raven.Server.Documents.ETL.Stats;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.Replication.ReplicationItems;
using Raven.Server.Documents.Sharding;
using Raven.Server.Documents.TasksErrors;
using Raven.Server.Documents.TimeSeries;
using Raven.Server.NotificationCenter.Notifications;
using Raven.Server.NotificationCenter.Notifications.Details;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;

namespace Raven.Server.Documents.ETL.Providers.OLAP
{
    public sealed class OlapEtl : EtlProcess<ToOlapItem, OlapTransformedItems, OlapEtlConfiguration, OlapConnectionString, OlapEtlStatsScope, OlapEtlPerformanceOperation>
    {
        public const string OlaptEtlTag = "OLAP ETL";

        public readonly OlapEtlMetricsCountersManager OlapMetrics = new OlapEtlMetricsCountersManager();

        private OlapTimer _timer;
        private static readonly IEnumerator<ToOlapItem> EmptyEnumerator = Enumerable.Empty<ToOlapItem>().GetEnumerator();

        private OlapEtlStatsScope _uploadScope;
        private readonly UploaderSettings _uploaderSettings;

        public OlapEtl(Transformation transformation, OlapEtlConfiguration configuration, DocumentDatabase database, ServerStore serverStore)
            : base(transformation, configuration, database, serverStore, OlaptEtlTag)
        {
            Metrics = OlapMetrics;

            _uploaderSettings = UploaderSettings.GenerateUploaderSettingsForOlap(database, Name, Configuration.Connection.S3Settings, Configuration.Connection.AzureSettings, Configuration.Connection.GlacierSettings, Configuration.Connection.GoogleCloudSettings, Configuration.Connection.FtpSettings);

            UpdateTimer(LastProcessState.LastBatchTime);
        }

        public override EtlType EtlType => EtlType.Olap;

        public override bool ShouldTrackCounters() => false;

        public override bool ShouldTrackTimeSeries() => false;

        protected override void WaitBeforeFirstRun()
        {
            if (Database is ShardedDocumentDatabase)
                return;

            _waitForChanges.Wait(CancellationToken);
        }

        public override void NotifyAboutWork(DatabaseChange change)
        {
            // intentionally not setting _waitForChanges here
            // _waitForChanges is being set by the timer
        }

        protected override OlapEtlStatsScope CreateScope(EtlRunStats stats)
        {
            return new OlapEtlStatsScope(stats);
        }

        protected override bool ShouldTrackAttachmentTombstones()
        {
            return false;
        }

        protected override bool ShouldFilterOutHiLoDocument()
        {
            return true;
        }

        protected override IEnumerator<ToOlapItem> ConvertDocsEnumerator(DocumentsOperationContext context, IEnumerator<Document> docs, string collection)
        {
            return new DocumentsToOlapItems(docs, collection);
        }

        protected override IEnumerator<ToOlapItem> ConvertTombstonesEnumerator(DocumentsOperationContext context, IEnumerator<Tombstone> tombstones, string collection, bool trackAttachments)
        {
            return EmptyEnumerator;
        }

        protected override IEnumerator<ToOlapItem> ConvertAttachmentTombstonesEnumerator(DocumentsOperationContext context, IEnumerator<Tombstone> tombstones, List<string> collections)
        {
            throw new NotSupportedException("Attachment tombstones aren't supported by OLAP ETL");
        }

        protected override IEnumerator<ToOlapItem> ConvertCountersEnumerator(DocumentsOperationContext context, IEnumerator<CounterGroupDetail> counters, string collection)
        {
            throw new NotSupportedException("Counters aren't supported by OLAP ETL");
        }

        protected override IEnumerator<ToOlapItem> ConvertTimeSeriesEnumerator(DocumentsOperationContext context, IEnumerator<TimeSeriesSegmentEntry> timeSeries, string collection)
        {
            // RavenDB-16308
            throw new NotSupportedException("Time Series are currently not supported by OLAP ETL");
        }

        protected override IEnumerator<ToOlapItem> ConvertTimeSeriesDeletedRangeEnumerator(DocumentsOperationContext context, IEnumerator<TimeSeriesDeletedRangeItem> timeSeries, string collection)
        {
            throw new NotSupportedException("Time series deletes aren't supported by OLAP ETL");
        }

        protected override EtlTransformer<ToOlapItem, OlapTransformedItems, OlapEtlStatsScope, OlapEtlPerformanceOperation> GetTransformer(DocumentsOperationContext context, OlapEtlStatsScope stats)
        {
            return new OlapDocumentTransformer(Transformation, Database, context, Configuration);
        }

        protected override bool ExtractionLimitReached(DocumentsOperationContext ctx, OlapEtlStatsScope stats, ToOlapItem currentItem, int batchSize)
        {
            if (stats.NumberOfExtractedItems[EtlItemType.Document] >= Database.Configuration.Etl.OlapMaxNumberOfExtractedDocuments)
            {
                var reason = $"Stopping the batch because it has already processed max number of extracted documents : {stats.NumberOfExtractedItems[EtlItemType.Document]}";

                if (Logger.IsInfoEnabled)
                    Logger.Info($"[{Name}] {reason}");

                stats.RecordBatchTransformationCompleteReason(reason);

                return true;
            }

            return false;
        }

        protected override int LoadInternal(IEnumerable<OlapTransformedItems> records, DocumentsOperationContext context, OlapEtlStatsScope scope)
        {
            if (_forTestingPurposes?.SimulateLoadFailure == true)
                throw new InvalidOperationException(nameof(_forTestingPurposes.SimulateLoadFailure));

            var count = 0;
            var uploadedFiles = new List<UploadInfo>();
            var localFiles = new List<string>();
            var outerScope = scope.For(EtlOperations.LoadLocal, start: false);
            try
            {
                foreach (var transformed in records)
                {
                    outerScope.NumberOfFiles++;

                    using (outerScope.Start())
                    using (var loadScope = outerScope.For($"{EtlOperations.LoadLocal}/{outerScope.NumberOfFiles}"))
                    {
                        string localPath = transformed.GenerateFile(out UploadInfo uploadInfo);
                        localFiles.Add(localPath);

                        loadScope.FileName = uploadInfo.FileName;
                        loadScope.NumberOfFiles = 1;

                        count += transformed.Count;

                        if (AnyRemoteDestinations == false) 
                            continue;

                        UploadToRemoteDestinations(localPath, uploadInfo, scope);
                        uploadedFiles.Add(uploadInfo);
                    }
                }
            }
            catch (Exception)
            {
                // an error occurred during the upload phase.
                // try delete the uploaded files in order to avoid duplicates.
                // we will re upload these files in the next batch.

                foreach (var uploadInfo in uploadedFiles)
                {
                    TryDeleteFromRemoteDestinations(uploadInfo);
                }

                foreach (var file in localFiles)
                {
                    IOExtensions.DeleteFile(file);
                }

                localFiles.Clear();

                throw;
            }
            finally
            {
                if (Configuration.Connection.LocalSettings == null)
                {
                    foreach (var file in localFiles)
                    {
                        IOExtensions.DeleteFile(file);
                    }
                }

            }

            return count;
        }

        protected override void AfterAllBatchesCompleted(DateTime lastBatchTime, bool lastBatchLoaded)
        {
            _forTestingPurposes?.OnAfterAllBatchesCompleted?.Invoke();

            try
            {
                if (Statistics.LastProcessedEtag > 0 && lastBatchLoaded)
                    SaveLastBatchTime(lastBatchTime);
            }
            finally
            {
                UpdateTimer(lastBatchTime);
            }
        }

        private void SaveLastBatchTime(DateTime lastBatchTime)
        {
            DateTime? lastErrorTime = null;

            while (true)
            {
                try
                {
                    using (var operationCancelToken = new OperationCancelToken(CancellationToken))
                    {
                        AsyncHelpers.RunSync(() => BackupHelper.RunWithRetriesAsync(maxRetries: 3, () =>
                            {
                                try
                                {
                                    _forTestingPurposes?.BeforeSavingLastBatchTime?.Invoke();

                                    UpdateEtlProcessState(LastProcessState, lastBatchTime);
                                }
                                catch (AggregateException e) when (e.InnerException is TimeoutException timeout)
                                {
                                    ExceptionDispatchInfo.Throw(timeout);
                                }

                                return Task.FromResult(0L);
                            },
                            infoMessage: "Saving the last batch time in the cluster",
                            errorMessage: "Failed to save the last batch time in the cluster",
                            smugglerResult: null, operationCancelToken: operationCancelToken));
                    }

                    return;
                }
                catch (Exception e) when (CancellationToken.IsCancellationRequested == false)
                {
                    // retry only the save, with fallback - leaving to the outer loop of Run() would export the pending changes right away, off schedule
                    if (Logger.IsWarnEnabled)
                        Logger.Warn($"{Tag} Failed to save the last batch time of ETL process '{Name}'", e);

                    EnterFallbackMode(e, lastErrorTime);
                    lastErrorTime = Database.Time.GetUtcNow();

                    RecordLoadError(e.ToString(), TaskErrorStep.Persistence, count: 0);

                    WaitHandle.WaitAny(new[] { CancellationToken.WaitHandle, ForceBatchRetryEvent.WaitHandle }, FallbackTime ?? TimeSpan.Zero);

                    CancellationToken.ThrowIfCancellationRequested();

                    ForceBatchRetryEvent.Reset();
                    FallbackTime = null;
                }
            }
        }

        private void UpdateTimer(DateTime? lastBatchTime)
        {
            var nextRunOccurrence = GetNextRunOccurrence(Configuration.RunFrequency, lastBatchTime);

            var now = SystemTime.UtcNow;
            var timeSpan = nextRunOccurrence - now;

            TimeSpan nextRunTimeSpan;
            if (timeSpan.Ticks <= 0)
            {
                nextRunTimeSpan = TimeSpan.Zero;
                nextRunOccurrence = now;
            }
            else
            {
                if (_timer?.NextBackup?.DateTime == nextRunOccurrence)
                    return;

                nextRunTimeSpan = timeSpan;
            }

            UpdateTimerInternal(new NextBackup
            {
                TimeSpan = nextRunTimeSpan,
                DateTime = nextRunOccurrence
            });
        }

        private void UpdateTimerInternal(NextBackup nextRun)
        {
            if (Configuration.Disabled || CancellationToken.IsCancellationRequested)
                return;

            _timer?.Dispose();

            if (Logger.IsInfoEnabled)
                Logger.Info($"OLAP ETL '{Name}' : Next run is in {nextRun.TimeSpan.TotalMinutes} minutes.");

            var timer = new Timer(_ => _waitForChanges.Set(), state: nextRun, dueTime: nextRun.TimeSpan, period: Timeout.InfiniteTimeSpan);

            _timer = new OlapTimer
            {
                Timer = timer,
                CreatedAt = DateTime.UtcNow,
                NextBackup = nextRun
            };

            if (CancellationToken.IsCancellationRequested)
                DisposeTimer();
        }

        protected override void OnProcessStopped()
        {
            DisposeTimer();
        }

        public override void Dispose()
        {
            // a process that was never started (e.g. its transformation is disabled) isn't stopped, but its constructor created the timer
            DisposeTimer();

            base.Dispose();
        }

        private void DisposeTimer()
        {
            _timer?.Dispose();
            _timer = null;
        }

        private DateTime GetNextRunOccurrence(string runFrequency, DateTime? lastBatchTime = null)
        {
            if (string.IsNullOrWhiteSpace(runFrequency))
                return default;

            try
            {
                var backupParser = CrontabSchedule.Parse(runFrequency);
                return backupParser.GetNextOccurrence(lastBatchTime ?? default);
            }
            catch (Exception e)
            {
                var message = "Couldn't parse OLAP ETL " +
                              $"frequency {runFrequency}, task id: {Configuration.TaskId}, " +
                              $"ETL name: {Name} , error: {e.Message}";
                
                if (Logger.IsErrorEnabled)
                    Logger.Error(message);
                
                RecordConfigurationError(message);

                return default;
            }
        }

        private void UploadToRemoteDestinations(string localPath, UploadInfo uploadInfo, OlapEtlStatsScope scope)
        {
            CancellationToken.ThrowIfCancellationRequested();
            
            _uploaderSettings.FilePath = localPath;
            _uploaderSettings.FileName = uploadInfo.FileName;
            _uploaderSettings.FolderName = uploadInfo.FolderName;

            using var operationCancelToken = new OperationCancelToken(CancellationToken);
            var backupUploader = new BackupUploader(_uploaderSettings, retentionPolicyParameters: null, Logger, FileUploaderBase.GenerateUploadResult(), onProgress: ProgressNotification, operationCancelToken);

            try
            {
                OlapEtlStatsScope outerScope = null;
                if (backupUploader.AnyUploads)
                {
                    outerScope = scope.For(EtlOperations.LoadUpload, start: true);
                    outerScope.NumberOfFiles++;

                    _uploadScope = outerScope.For($"{EtlOperations.LoadUpload}/{outerScope.NumberOfFiles}", start: true);
                    _uploadScope.FileName = uploadInfo.FileName;
                    _uploadScope.NumberOfFiles = 1;
                }

                using (outerScope)
                using (_uploadScope)
                    backupUploader.ExecuteUpload();
            }
            finally
            {
                _uploadScope = null;
            }
        }

        private void TryDeleteFromRemoteDestinations(UploadInfo uploadInfo)
        {
            CancellationToken.ThrowIfCancellationRequested();

            _uploaderSettings.FilePath = null;
            _uploaderSettings.FileName = uploadInfo.FileName;
            _uploaderSettings.FolderName = uploadInfo.FolderName;

            using var operationCancelToken = new OperationCancelToken(CancellationToken);
            var backupUploader = new BackupUploader(_uploaderSettings, retentionPolicyParameters: null, Logger, FileUploaderBase.GenerateUploadResult(), onProgress: ProgressNotification, operationCancelToken);

            try
            {
                backupUploader.ExecuteDelete();
            }
            catch
            {
                // ignore
            }
        }

        private void ProgressNotification(IOperationProgress progress)
        {
            var uploadScope = _uploadScope;
            if (uploadScope == null)
                return;

            var backupProgress = progress as BackupProgress;
            if (backupProgress == null)
                return;

            uploadScope.AzureUpload = GetUploadProgress(backupProgress.AzureBackup);
            uploadScope.FtpUpload = GetUploadProgress(backupProgress.FtpBackup);
            uploadScope.GlacierUpload = GetUploadProgress(backupProgress.GlacierBackup);
            uploadScope.GoogleCloudUpload = GetUploadProgress(backupProgress.GoogleCloudBackup);
            uploadScope.S3Upload = GetUploadProgress(backupProgress.S3Backup);

            static UploadProgress GetUploadProgress(CloudUploadStatus current)
            {
                if (current == null || current.Skipped)
                    return null;

                return current.UploadProgress;
            }
        }

        private bool AnyRemoteDestinations =>
            BackupConfiguration.CanBackupUsing(_uploaderSettings.S3Settings) || 
            BackupConfiguration.CanBackupUsing(_uploaderSettings.GlacierSettings) || 
            BackupConfiguration.CanBackupUsing(_uploaderSettings.AzureSettings) || 
            BackupConfiguration.CanBackupUsing(_uploaderSettings.GoogleCloudSettings) || 
            BackupConfiguration.CanBackupUsing(_uploaderSettings.FtpSettings);

        private TestingStuff _forTestingPurposes;

        internal TestingStuff ForTestingPurposesOnly()
        {
            if (_forTestingPurposes != null)
                return _forTestingPurposes;

            return _forTestingPurposes = new TestingStuff(this);
        }

        internal sealed class TestingStuff
        {
            private readonly OlapEtl _parent;

            internal TestingStuff(OlapEtl parent)
            {
                _parent = parent;
            }

            internal Action OnAfterAllBatchesCompleted;

            internal Action BeforeSavingLastBatchTime;

            internal bool SimulateLoadFailure;

            internal void TriggerScheduledRun() => _parent._waitForChanges.Set();

            internal bool IsStopped => _parent.CancellationToken.IsCancellationRequested;

            internal Timer ScheduledRunTimer => _parent._timer?.Timer;
        }
    }

    public sealed class OlapTimer : IDisposable
    {
        public Timer Timer { get; set; }

        public NextBackup NextBackup { get; set; }

        public DateTime CreatedAt { get; set; }

        public void Dispose()
        {
            Timer?.Dispose();
        }
    }
}

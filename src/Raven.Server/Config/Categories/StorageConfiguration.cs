using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.ComponentModel;
using Microsoft.Extensions.Configuration;
using Raven.Server.Config.Attributes;
using Raven.Server.Config.Settings;
using Raven.Server.ServerWide;
using Sparrow;
using Sparrow.Platform;
using Sparrow.Server.LowMemory;
using Sparrow.Server.Platform;

using Voron;

namespace Raven.Server.Config.Categories
{
    [ConfigurationCategory(ConfigurationCategoryType.Storage)]
    public sealed class StorageConfiguration : ConfigurationCategory
    {
        public StorageConfiguration()
        {
            // On Windows, DiscardVirtualMemory can result in high CPU usage due to contention on the
            // PTE entry (in Win Server 2016 and Win Server 2019), we want to avoid it by default.
            // On arm64 Linux kernels [7.0..7.1.9) madvise(MADV_DONTNEED) triggers CVE-2026-74674
            DiscardVirtualMemory = PlatformDetails.RunningOnPosix && HasStalePagingStructureCacheBug() == false;

            // On Windows a hole punch (FSCTL_SET_ZERO_DATA) makes NTFS walk the whole mapped section - seconds on a large file 
            // while holding a kernel level lock. On Posix the equivalent call is cheap, so we keep punching inline there.
            PunchSparseRegionsOnIdleOnly = PlatformDetails.RunningOnWindows;

            GlobalScratchMemoryLimit = MemoryInformation.TotalPhysicalMemory / 10; // ScratchMemoryBudget.DefaultFractionOfPhysicalMemory

            // kernel 6.16+ keeps file data in large page-cache folios capped by read_ahead_kb; one dirty page writes back the whole folio
            ReadAheadKbAlertThreshold = PlatformDetails.RunningOnLinux && Environment.OSVersion.Version >= new Version(6, 16) ? 32 : 128;
        }

        // CVE-2026-74674: on arm64 Linux, kernels [7.0, 7.1.9)
        private static bool HasStalePagingStructureCacheBug()
        {
            if (PlatformDetails.RunningOnLinux == false || RuntimeInformation.ProcessArchitecture != Architecture.Arm64)
                return false;

            Version kernel = Environment.OSVersion.Version;
            return kernel >= new Version(7, 0) && kernel < new Version(7, 1, 9);
        }

        [Description("You can use this setting to specify whether to disable or enable discard virtual memory. Enabled by default on Posix, except on arm64 Linux kernels 7.0 up to 7.1.9 (CVE-2026-74674). Disabled by default on Windows.")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [ConfigurationEntry("Storage.DiscardVirtualMemory", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public bool DiscardVirtualMemory { get; set; }

        [Description("You can use this setting to specify a different path to temporary files. By default it is empty, which means that temporary files will be created at same location as data file.")]
        [DefaultValue(null)]
        [ConfigurationEntry("Storage.TempPath", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public PathSetting TempPath { get; set; }

        [Description("Use the 32 bits memory mapped pager, even when running in 64 bits")]
        [DefaultValue(false)]
        [ConfigurationEntry("Storage.ForceUsing32BitsPager", ConfigurationEntryScope.ServerWideOnly)]
        public bool ForceUsing32BitsPager { get; set; }

        [Description("Enables memory prefetching mechanism if OS supports it")]
        [DefaultValue(true)]
        [ConfigurationEntry("Storage.EnablePrefetching", ConfigurationEntryScope.ServerWideOnly)]
        public bool EnablePrefetching { get; set; }

        [Description("Enable metrics collections for each I/O operation made by RavenDB")]
        [DefaultValue(true)]
        [ConfigurationEntry("Storage.IO.Metrics.Enabled", ConfigurationEntryScope.ServerWideOnly)]
        public bool EnableIoMetrics { get; set; }

        [Description("Maximum concurrent flushes")]
        [DefaultValue(10)]
        [ConfigurationEntry("Storage.MaxConcurrentFlushes", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int MaxConcurrentFlushes { get; set; }

        [Description("Number of journal writes that may be in flight concurrently (in flight transactions).")]
        [MinValue(1)]
        [DefaultValue(4)]
        [ConfigurationEntry("Storage.MaxConcurrentJournalWrites", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int MaxConcurrentJournalWrites { get; set; }

        [Description("EXPERT: Journal writes become eligible for pipelining once their measured write latency exceeds this value (ticks, 10,000 per millisecond). Pipelining also requires small write batches - large batches are bandwidth bound and stay on the group-commit path. Set to 0 to make writes always eligible.")]
        [DefaultValue(20_000)]
        [ConfigurationEntry("Storage.PipelineJournalWritesAboveLatencyInTicks", ConfigurationEntryScope.ServerWideOnly)]
        public long PipelineJournalWritesAboveLatencyInTicks { get; set; }

        [Description("EXPERT: The journal write size that batch consolidation aims for. 0 (the default) lets the server adapt the target at runtime from measured throughput.")]
        [DefaultValue(0)]
        [SizeUnit(SizeUnit.Kilobytes)]
        [ConfigurationEntry("Storage.ConsolidationTargetWriteSizeInKb", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public Size ConsolidationTargetWriteSize { get; set; }

        [Description("Time to sync after flush in seconds")]
        [DefaultValue(30)]
        [TimeUnit(TimeUnit.Seconds)]
        [ConfigurationEntry("Storage.TimeToSyncAfterFlushInSec", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        [ConfigurationEntry("Storage.TimeToSyncAfterFlashInSec", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public TimeSetting TimeToSyncAfterFlush { get; set; }

        [Description("Number of concurrent syncs per physical drive")]
        [MinValue(3)]
        [DefaultValue(3)]
        [ConfigurationEntry("Storage.NumberOfConcurrentSyncsPerPhysicalDrive", ConfigurationEntryScope.ServerWideOnly)]
        public int NumberOfConcurrentSyncsPerPhysicalDrive { get; set; }

        [Description("Compress transactions above size (value in KB)")]
        [DefaultValue(32)]
        [SizeUnit(SizeUnit.Kilobytes)]
        [ConfigurationEntry("Storage.CompressTxAboveSizeInKb", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public Size CompressTxAboveSize { get; set; }

        [Description("Max size of .buffers files")]
        [DefaultValue(null)]
        [SizeUnit(SizeUnit.Megabytes)]
        [ConfigurationEntry("Storage.MaxScratchBufferSizeInMb", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public Size? MaxScratchBufferSize { get; set; }


        [Description("The most memory that the scratch buffers of all storage environments on the server hold without a file on disk. Scratch pages come from this memory first and from scratch files when it is used up or memory is low; idle environments give their memory back. Default: 10% of the physical memory (or of the container memory limit). Set 0 to use scratch files only.")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [SizeUnit(SizeUnit.Megabytes)]
        [ConfigurationEntry("Storage.GlobalScratchMemoryLimitInMb", ConfigurationEntryScope.ServerWideOnly)]
        public Size GlobalScratchMemoryLimit { get; set; }
        
        [Description("Max size of write ahead journals that Voron will use.")]
        [DefaultValue(256)]
        [SizeUnit(SizeUnit.Megabytes)]
        [ConfigurationEntry("Storage.MaxJournalFileSizeInMb", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public Size MaxJournalFileSize { get; set; }

        [Description("Size of the batch that will be requested to the OS from disk when prefetching (value in powers of 2). Some OSs may not honor certain values. Experts only.")]
        [DefaultValue(4096)]
        [SizeUnit(SizeUnit.Kilobytes)]
        [ConfigurationEntry("Storage.PrefetchBatchSizeInKb", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public Size PrefetchBatchSize { get; set; }

        [Description("Minimal available free space in percentages on any disk used by a database before creating an alert. Set to null to disable.")]
        [DefaultValue(15)]
        [ConfigurationEntry("Storage.FreeSpaceAlertThresholdInPercentages", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int? FreeSpaceAlertThresholdInPercentages { get; set; }

        [Description("Minimal available free space in megabytes on any disk used by a database before creating an alert. Set to null to disable.")]
        [DefaultValue(1024)]
        [SizeUnit(SizeUnit.Megabytes)]
        [ConfigurationEntry("Storage.FreeSpaceAlertThresholdInMb", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public Size? FreeSpaceAlertThreshold { get; set; }

        [Description("Number of Journals files for each storage, before forcing a sync and removing unused journal files.")]
        [DefaultValue(2)]
        [ConfigurationEntry("Storage.SyncJournalsCountThreshold", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int SyncJournalsCountThreshold { get; set; }

        [Description("Block size for paced dirty-data writeback before the durability barrier to prevent blocking journal writes; set to 0 to disable and use monolithic fsync.")]
        [DefaultValue(32)]
        [ConfigurationEntry("Storage.SyncWritebackBlockSizeInMb", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int SyncWritebackBlockSizeInMb { get; set; }

        [Description("Moving-average sync cost threshold per device; exceeding this value switches writeback from trickle to drain mode to handle elevated I/O latency or exhausted burst credits.")]
        [DefaultValue(100)]
        [ConfigurationEntry("Storage.SyncWritebackBarrierCostThresholdInMs", ConfigurationEntryScope.ServerWideOnly)]
        public int SyncWritebackBarrierCostThresholdInMs { get; set; }

        [Description("Minimum contiguous dirty run for paced writeback; shorter runs are left to the OS writeback to avoid burning the device IOPS budget on unmergeable small requests. Set to 0 to write back every dirty run.")]
        [DefaultValue(64)]
        [ConfigurationEntry("Storage.SyncWritebackMinContiguousSizeInKb", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int SyncWritebackMinContiguousSizeInKb { get; set; }

        [Description("Amount of unsynced data that triggers a sync of the data file.")]
        [DefaultValue(256)]
        [SizeUnit(SizeUnit.Megabytes)]
        [ConfigurationEntry("Storage.MaxUnsyncedSizeBeforeSyncInMb", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public Size MaxUnsyncedSizeBeforeSync { get; set; }

        [Description("Hard bound on delaying the sync of the data file. A sparse dirty set may delay the sync past Storage.MaxUnsyncedSizeBeforeSyncInMb to consolidate scattered writes, but never past this.")]
        [DefaultValue(768)]
        [SizeUnit(SizeUnit.Megabytes)]
        [ConfigurationEntry("Storage.MaxUnsyncedSizeBeforeMandatorySyncInMb", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public Size MaxUnsyncedSizeBeforeMandatorySync { get; set; }

        [Description("Time-weighted device queue depth threshold (iostat aqu-sz, averaged over 1 second samples) that switches writeback from trickle to paced drain mode; reverts when queue stays below 60% of this value for 30 seconds.")]
        [DefaultValue(5)]
        [ConfigurationEntry("Storage.SyncWritebackDrainQueueDepthThreshold", ConfigurationEntryScope.ServerWideOnly)]
        public int SyncWritebackDrainQueueDepthThreshold { get; set; }
        
        [Description("EXPERT: Determine the acceleration level that Voron will use when compressing journals.")]
        [DefaultValue(1)]
        [ConfigurationEntry("Storage.JournalsCompressionAcceleration", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int JournalsCompressionAcceleration { get; set; }

        [Description("Compression algorithm for journal transactions. Auto picks Zstd on a bandwidth-capped volume, where its better ratio buys back device budget, and Lz4 on a measured-fast device, where CPU is the constraint.")]
        [DefaultValue(JournalCompressionAlgorithm.Auto)]
        [ConfigurationEntry("Storage.JournalsCompressionAlgorithm", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public JournalCompressionAlgorithm JournalsCompressionAlgorithm { get; set; }

        /// <summary>
        /// Specifies the time interval between each IoMetrics Cleaner run
        /// </summary>
        [Description("Time (in hours) between IO Metrics cleanup")]
        [DefaultValue(24)]
        [TimeUnit(TimeUnit.Hours)]
        [ConfigurationEntry("Storage.IoMetricsCleanupIntervalInHrs", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public TimeSetting IoMetricsCleanupInterval { get; set; }

        [Description("EXPERT: A command or executable to run when creating/opening a directory (storage environment). RavenDB will execute: command [user-arg-1] ... [user-arg-n] <environment-type> <database-name> <data-dir-path> <temp-dir-path> <journal-dir-path>")]
        [DefaultValue(null)]
        [ConfigurationEntry("Storage.OnDirectoryInitialize.Exec", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        [ConfigurationEntry("Storage.OnCreateDirectory.Exec", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public string OnDirectoryInitializeExec { get; set; }

        [Description("EXPERT: The optional user arguments for the 'Storage.OnDirectoryInitialize.Exec' command or executable. The arguments must be escaped for the command line.")]
        [DefaultValue(null)]
        [ConfigurationEntry("Storage.OnDirectoryInitialize.Exec.Arguments", ConfigurationEntryScope.ServerWideOrPerDatabase, isSecured: true)]
        [ConfigurationEntry("Storage.OnCreateDirectory.Exec.Arguments", ConfigurationEntryScope.ServerWideOrPerDatabase, isSecured: true)]
        public string OnDirectoryInitializeExecArguments { get; set; }

        [Description("EXPERT: The number of seconds to wait for the OnDirectoryInitialize executable to exit. Default: 30 seconds")]
        [DefaultValue(30)]
        [TimeUnit(TimeUnit.Seconds)]
        [ConfigurationEntry("Storage.OnDirectoryInitialize.Exec.TimeoutInSec", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        [ConfigurationEntry("Storage.OnCreateDirectory.Exec.TimeoutInSec", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public TimeSetting OnDirectoryInitializeExecTimeout { get; set; }

        [Description("EXPERT: Allows to load a database regardless journal errors that can be thrown during the recovery operation on startup. Since journals are mandatory to properly start a database, the usage of this option is dangerous")]
        [DefaultValue(null)]
        [ConfigurationEntry("Storage.Dangerous.IgnoreInvalidJournalErrors", ConfigurationEntryScope.ServerWideOnly)]
        public bool? IgnoreInvalidJournalErrors { get; set; }

        [Description("EXPERT: Skip checksum validation on database loading process")]
        [DefaultValue(false)]
        [ConfigurationEntry("Storage.Dangerous.SkipChecksumValidationOnDatabaseLoading", ConfigurationEntryScope.ServerWideOnly)]
        public bool SkipChecksumValidationOnDatabaseLoading { get; set; }

        [Description("EXPERT: Allows to load a database regardless encountered data integrity errors of already synced transactions in journals during the recovery operation on startup")]
        [DefaultValue(true)]
        [ConfigurationEntry("Storage.IgnoreDataIntegrityErrorsOfAlreadySyncedTransactions", ConfigurationEntryScope.ServerWideOnly)]
        public bool IgnoreDataIntegrityErrorsOfAlreadySyncedTransactions { get; set; }

        [Description("EXPERT: Disable encryption buffer pooling.")]
        [DefaultValue(false)]
        [ConfigurationEntry("Storage.Encrypted.DisableBuffersPooling", ConfigurationEntryScope.ServerWideOnly)]
        public bool DisableEncryptionBuffersPooling { get; set; }

        [Description("Max number of recyclable journals that will be reused. ")]
        [DefaultValue(32)]
        [MinValue(0)]
        [ConfigurationEntry("Storage.MaxNumberOfRecyclableJournals", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int MaxNumberOfRecyclableJournals { get; set; }

        [Description("Disable further usage of sparse regions for the FS to reclaim free pages. In order to clear existing sparse regions you need to do that manually.")]
        [DefaultValue(false)]
        [ConfigurationEntry("Storage.DisableSparseRegions", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public bool DisableSparseRegions { get; set; }

        [Description("Punch the sparse regions freed by a flush only once the environment has been idle, instead of at the end of every sync cycle. Enabled by default on Windows, where FSCTL_SET_ZERO_DATA is quite expensive. Disabled by default on Posix, where punching a hole is cheap.")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [ConfigurationEntry("Storage.PunchSparseRegionsOnIdleOnly", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public bool PunchSparseRegionsOnIdleOnly { get; set; }

        [Description("How long an environment must be without write activity before the sparse regions accumulated by its flushes are punched. Only relevant when Storage.PunchSparseRegionsOnIdleOnly is set.")]
        [DefaultValue(5)]
        [MinValue(0)]
        [TimeUnit(TimeUnit.Minutes)]
        [ConfigurationEntry("Storage.TimeToPunchSparseRegionsAfterIdleInMin", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public TimeSetting TimeToPunchSparseRegionsAfterIdle { get; set; }

        [Description("EXPERT: I/O for flush and sync operation is issued for a low priority thread, giving transaction commits higher priority")]
        [DefaultValue(false)]
        [ConfigurationEntry("Storage.LowPriorityFlushAndSync", ConfigurationEntryScope.ServerWideOnly)]
        public bool LowPriorityFlushAndSync { get; set; }
        
        [Description("EXPERT: The queue size to use for I/O ring operations (Linux), minimum 3. Use -1 to disable I/O ring entirely, which is only honored when Storage.WriteMode=Auto.")]
        [DefaultValue(1024)]
        [ConfigurationEntry("Storage.IoRingQueueSize", ConfigurationEntryScope.ServerWideOnly)]
        public int IoRingQueueSize { get; set; }

        [Description("EXPERT: The number of data files (one per database, index and internal store) that can be open with the I/O ring (Linux) at the same time. Opening a data file beyond this number fails. By default, the process's limit on open files (RLIMIT_NOFILE). The I/O ring holds at most the process's limit on open files, and older kernels (such as 5.10) at most 32768 files.")]
        [DefaultValue(null)]
        [ConfigurationEntry("Storage.IoRingMaxFiles", ConfigurationEntryScope.ServerWideOnly)]
        public int? IoRingMaxFiles { get; set; }

        [Description("EXPERT: The write mode for writing to the data file (Auto/VectoredFileIo/FileIo/IoRing/Mmap). IoRing is supported on Linux only, Mmap on Windows only, and VectoredFileIo everywhere except Windows. On Windows, Auto writes data files through a memory-mapped view (Mmap) and FileIo writes them with WriteFile.")]
        [DefaultValue(Pal.RvnWriteMode.Auto)]
        [ConfigurationEntry("Storage.WriteMode", ConfigurationEntryScope.ServerWideOnly)]
        public Pal.RvnWriteMode WriteMode { get; set; }

        [Description("EXPERT: The number of data files that can be registered with the prefetch I/O ring (Linux). Opening a data file beyond this number fails. By default, the process's limit on open files (RLIMIT_NOFILE). 0 disables the ring and the read-ahead of data files.")]
        [DefaultValue(null)]
        [ConfigurationEntry("Storage.PrefetchRingMaxFiles", ConfigurationEntryScope.ServerWideOnly)]
        public int? PrefetchRingMaxFiles { get; set; }

        [Description("EXPERT: The number of prefetch requests the prefetch I/O ring (Linux) keeps in flight.")]
        [DefaultValue(256)]
        [ConfigurationEntry("Storage.PrefetchRingEntries", ConfigurationEntryScope.ServerWideOnly)]
        public int PrefetchRingEntries { get; set; }

        [Description("EXPERT: The number of prefetch requests waiting for the prefetch I/O ring (Linux), rounded up to a power of two; further requests are dropped.")]
        [DefaultValue(8192)]
        [ConfigurationEntry("Storage.PrefetchRingQueueSize", ConfigurationEntryScope.ServerWideOnly)]
        public int PrefetchRingQueueSize { get; set; }

        [Description("Threshold (in KB) for the block device read_ahead_kb alert raised on server startup on Linux. If any block device's read_ahead_kb exceeds this value, a warning alert is raised. Set to null to disable the check.")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [MinValue(0)]
        [ConfigurationEntry("Storage.ReadAheadKbAlertThresholdInKb", ConfigurationEntryScope.ServerWideOnly)]
        public int? ReadAheadKbAlertThreshold { get; set; }

        public override void Initialize(IConfigurationRoot settings, HashSet<string> settingsNames, IConfigurationRoot serverWideSettings, HashSet<string> serverWideSettingsNames, ResourceType type, string resourceName)
        {
            base.Initialize(settings, settingsNames, serverWideSettings, serverWideSettingsNames, type, resourceName);

            if (type != ResourceType.Server)
                return;

            ValidateIoRingConfiguration();
            ValidatePrefetchRingConfiguration();
        }

        private void ValidatePrefetchRingConfiguration()
        {
            if (PrefetchRingMaxFiles < 0)
                throw new InvalidOperationException(
                    $"'{RavenConfiguration.GetKey(x => x.Storage.PrefetchRingMaxFiles)}' is set to {PrefetchRingMaxFiles}. Use 0 to disable the prefetch ring, or a positive number of data files.");
            if (PrefetchRingEntries < 1)
                throw new InvalidOperationException($"'{RavenConfiguration.GetKey(x => x.Storage.PrefetchRingEntries)}' is set to {PrefetchRingEntries}, it must be at least 1.");
            if (PrefetchRingQueueSize < 1)
                throw new InvalidOperationException($"'{RavenConfiguration.GetKey(x => x.Storage.PrefetchRingQueueSize)}' is set to {PrefetchRingQueueSize}, it must be at least 1.");
        }

        private void ValidateIoRingConfiguration()
        {
            var sizeKey = RavenConfiguration.GetKey(x => x.Storage.IoRingQueueSize);
            var modeKey = RavenConfiguration.GetKey(x => x.Storage.WriteMode);

            if (IoRingQueueSize != -1 && IoRingQueueSize < 3)
            {
                throw new InvalidOperationException(
                    $"'{sizeKey}' is set to {IoRingQueueSize}, which is not a valid I/O ring queue size. " +
                    $"Use -1 to disable I/O ring (only supported with '{modeKey}={Pal.RvnWriteMode.Auto}') or a value of at least 3.");
            }

            if (IoRingMaxFiles < 1)
            {
                var maxFilesKey = RavenConfiguration.GetKey(x => x.Storage.IoRingMaxFiles);
                throw new InvalidOperationException(
                    $"'{maxFilesKey}' is set to {IoRingMaxFiles}, but the I/O ring needs room for at least one data file. " +
                    $"Remove '{maxFilesKey}' to use the default (the process's limit on open files), or set '{modeKey}' to stop using the I/O ring.");
            }

            if (PlatformDetails.RunningOnLinux == false && WriteMode == Pal.RvnWriteMode.IoRing)
            {
                throw new InvalidOperationException(
                    $"'{modeKey}' is set to '{Pal.RvnWriteMode.IoRing}', which is supported on Linux only. Use '{modeKey}={Pal.RvnWriteMode.Auto}'.");
            }

            if (PlatformDetails.RunningOnWindows && WriteMode == Pal.RvnWriteMode.VectoredFileIo)
            {
                throw new InvalidOperationException(
                    $"'{modeKey}' is set to '{Pal.RvnWriteMode.VectoredFileIo}', which is not supported on Windows. " +
                    $"Use '{modeKey}={Pal.RvnWriteMode.Auto}', '{modeKey}={Pal.RvnWriteMode.Mmap}' or '{modeKey}={Pal.RvnWriteMode.FileIo}'.");
            }

            if (PlatformDetails.RunningOnWindows == false && WriteMode == Pal.RvnWriteMode.Mmap)
            {
                throw new InvalidOperationException(
                    $"'{modeKey}' is set to '{Pal.RvnWriteMode.Mmap}', which is supported on Windows only. Use '{modeKey}={Pal.RvnWriteMode.Auto}'.");
            }

            if (WriteMode == Pal.RvnWriteMode.IoRing && IoRingQueueSize == -1)
            {
                throw new InvalidOperationException(
                    $"'{modeKey}' is set to '{Pal.RvnWriteMode.IoRing}' but '{sizeKey}' is -1, which disables I/O ring. " +
                    $"Disabling I/O ring is only supported with '{modeKey}={Pal.RvnWriteMode.Auto}'. " +
                    $"Either set '{modeKey}={Pal.RvnWriteMode.Auto}' or use a '{sizeKey}' of at least 3.");
            }
        }
    }
}

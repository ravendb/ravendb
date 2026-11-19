using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.IO;
using System.IO.Compression;
using System.Linq;
using Microsoft.Extensions.Configuration;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server.Config.Attributes;
using Raven.Server.Config.Settings;
using Raven.Server.ServerWide;
using Sparrow.Backups;

namespace Raven.Server.Config.Categories
{
    [ConfigurationCategory(ConfigurationCategoryType.Backup)]
    public sealed class BackupConfiguration : ConfigurationCategory
    {
        public BackupConfiguration()
        {
            ZstdCompressionWorkers = GetDefaultZstdCompressionWorkers(Environment.ProcessorCount);
        }

        // compressing in parallel takes cores away from the database, worth it only when there are enough of them
        internal static int GetDefaultZstdCompressionWorkers(int processorCount) => processorCount switch
        {
            < 8 => 0,
            <= 16 => 2,
            _ => 4
        };

        [Description("Local backups can only be created under this root path.")]
        [DefaultValue(null)]
        [ConfigurationEntry("Backup.LocalRootPath", ConfigurationEntryScope.ServerWideOnly)]
        public PathSetting LocalRootPath { get; set; }

        [Description("You can use this setting to specify a different path to the temporary backup files (used when the local destination isn't specified). By default it is empty, which means that temporary files will be created at the same location as the data file.")]
        [DefaultValue(null)]
        [ConfigurationEntry("Backup.TempPath", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public PathSetting TempPath { get; set; }

        [Description("Semicolon seperated list of allowed backup destinations. If not specified, all destinations are allowed. Possible values: None, Local, Azure, AmazonGlacier, AmazonS3,GoogleCloud , FTP. Example list: \"Local;AmazonGlacier;AmazonS3\".")]
        [DefaultValue(null)]
        [ConfigurationEntry("Backup.AllowedDestinations", ConfigurationEntryScope.ServerWideOnly)]
        public string[] AllowedDestinations { get; set; }

        [Description("Semicolon seperated list of allowed AWS regions. If not specified, all regions are allowed. Example list: \"ap-northeast-1;ap-northeast-2;ap-south-1\".")]
        [DefaultValue(null)]
        [ConfigurationEntry("Backup.AllowedAwsRegions", ConfigurationEntryScope.ServerWideOnly)]
        public string[] AllowedAwsRegions { get; set; }

        [Description("Maximum number of databases that can back up at the same time. All shards and backup tasks of one database share one place.")]
        [DefaultValue(null)]
        [ConfigurationEntry("Backup.MaxNumberOfConcurrentBackups", ConfigurationEntryScope.ServerWideOnly)]
        public int? MaxNumberOfConcurrentBackups { get; set; }

        [Description("Maximum number of Read operations per second allowed during backup. This setting is used to limit the impact of backup operations on the database performance.")]
        [DefaultValue(null)]
        [ConfigurationEntry("Backup.MaxReadOpsPerSecond", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int? MaxReadOpsPerSecond { get; set; }

        [Description("Number of seconds between backup runner checks while the maximum number of concurrent backups is reached, if shorter than Backup.BackupRunnerFrequencyInSec. The runner also checks as soon as a concurrent backup place frees.")]
        [DefaultValue(30)]
        [MinValue(1)]
        [TimeUnit(TimeUnit.Seconds)]
        [ConfigurationEntry("Backup.ConcurrentBackupsDelayInSec", ConfigurationEntryScope.ServerWideOnly)]
        public TimeSetting ConcurrentBackupsDelay { get; set; }

        [Description("Number of minutes to delay the backup after entering the low memory state by the Server.")]
        [DefaultValue(10)]
        [TimeUnit(TimeUnit.Minutes)]
        [ConfigurationEntry("Backup.LowMemoryBackupDelayInMin", ConfigurationEntryScope.ServerWideOnly)]
        public TimeSetting LowMemoryBackupDelay { get; set; }

        [Description("Number of minutes after which the backup operation will timeout when cloud storage is used (in minutes).")]
        [DefaultValue(720)]
        [TimeUnit(TimeUnit.Minutes)]
        [ConfigurationEntry("Backup.CloudStorageOperationTimeoutInMin", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public TimeSetting CloudStorageOperationTimeout { get; set; }

        [Description("EXPERT: Indicates which library to use when doing Azure backups.")]
        [DefaultValue(false)]
        [ConfigurationEntry("Backup.Azure.Legacy", ConfigurationEntryScope.ServerWideOnly)]
        public bool AzureLegacy { get; set; }

        [Description("Compression algorithm that is used to perform backups.")]
        [DefaultValue(BackupCompressionAlgorithm.Zstd)]
        [ConfigurationEntry("Backup.Compression.Algorithm", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public BackupCompressionAlgorithm CompressionAlgorithm { get; set; }

        [Description("Compression level that is used to perform backups.")]
        [DefaultValue(CompressionLevel.Fastest)]
        [ConfigurationEntry("Backup.Compression.Level", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public CompressionLevel CompressionLevel { get; set; }

        [Description("Compression algorithm that is used to perform snapshot backups.")]
        [DefaultValue(SnapshotBackupCompressionAlgorithm.Zstd)]
        [ConfigurationEntry("Backup.Snapshot.Compression.Algorithm", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public SnapshotBackupCompressionAlgorithm SnapshotCompressionAlgorithm { get; set; }

        [Description("Compression level that is used to perform snapshot backups.")]
        [DefaultValue(CompressionLevel.Fastest)]
        [ConfigurationEntry("Backup.Snapshot.Compression.Level", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public CompressionLevel SnapshotCompressionLevel { get; set; }

        [Description("Number of worker threads compressing a backup (logical and snapshot) with Zstd, in parallel with reading the data. 0 compresses on the backup thread. Each worker needs its own compression context, so memory grows with the number of workers and the compression level. Default: 0 below 8 cores, 2 for 8-16 cores, 4 above.")]
        [DefaultValue(DefaultValueSetInConstructor)]
        [MinValue(0)]
        [ConfigurationEntry("Backup.Compression.Zstd.Workers", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public int ZstdCompressionWorkers { get; set; }

        [Description("Number of minutes, after which we will switch to a new responsible node for backup.")]
        [DefaultValue(30)]
        [TimeUnit(TimeUnit.Minutes)]
        [ConfigurationEntry("Backup.MoveToNewResponsibleNodeGracePeriodInMin", ConfigurationEntryScope.ServerWideOnly)]
        public TimeSetting MoveToNewResponsibleNodeGracePeriod { get; set; }

        [Description("Interval at which the server backup runner evaluates all scheduled backup tasks.")]
        [DefaultValue(60)]
        [MinValue(1)]
        [TimeUnit(TimeUnit.Seconds)]
        [ConfigurationEntry("Backup.BackupRunnerFrequencyInSec", ConfigurationEntryScope.ServerWideOnly)]
        public TimeSetting BackupRunnerFrequency { get; set; }

        [Description("Grace period after a database is loaded during which scheduled backups are skipped, to allow the database to fully initialize.")]
        [DefaultValue(60)]
        [MinValue(0)]
        [TimeUnit(TimeUnit.Seconds)]
        [ConfigurationEntry("Backup.DatabaseLoadedGracePeriodInSec", ConfigurationEntryScope.ServerWideOnly)]
        public TimeSetting DatabaseLoadedGracePeriod { get; set; }

        [Description("Grace period after the server starts during which scheduled backups are held, to allow the server to fully initialize.")]
        [DefaultValue(300)]
        [MinValue(0)]
        [TimeUnit(TimeUnit.Seconds)]
        [ConfigurationEntry("Backup.ServerStartupGracePeriodInSec", ConfigurationEntryScope.ServerWideOnly)]
        public TimeSetting ServerStartupGracePeriod { get; set; }

        [Description("Maximum number of backup statuses of idle databases that are sent to the cluster in a single command when their incremental backups are skipped because nothing changed.")]
        [DefaultValue(100)]
        [MinValue(1)]
        [ConfigurationEntry("Backup.MaxStatusUpdatesPerBatch", ConfigurationEntryScope.ServerWideOnly)]
        public int MaxStatusUpdatesPerBatch { get; set; }

        [Description("Keep an idle database loaded when its next backup is due within this number of minutes and it has changes since its last backup or its next backup is a full backup.")]
        [DefaultValue(5)]
        [MinValue(0)]
        [TimeUnit(TimeUnit.Minutes)]
        [ConfigurationEntry("Backup.KeepIdleDatabaseLoadedBeforeBackupInMin", ConfigurationEntryScope.ServerWideOnly)]
        public TimeSetting KeepIdleDatabaseLoadedBeforeBackup { get; set; }

        [Description("Number of days to keep backup history entries. An entry is removed when it is older than this period, except the most recent successful full backup of an existing backup task on a node that hosts the database.")]
        [DefaultValue(30)]
        [MinValue(1)]
        [TimeUnit(TimeUnit.Days)]
        [ConfigurationEntry("Backup.BackupHistoryRetentionPeriodInDays", ConfigurationEntryScope.ServerWideOrPerDatabase)]
        public TimeSetting BackupHistoryRetentionPeriod { get; set; }

        [Description("How often the server removes backup history entries that are older than the backup history retention period.")]
        [DefaultValue(1440)]
        [MinValue(1)]
        [TimeUnit(TimeUnit.Minutes)]
        [ConfigurationEntry("Backup.BackupHistoryCleanupIntervalInMin", ConfigurationEntryScope.ServerWideOnly)]
        public TimeSetting BackupHistoryCleanupInterval { get; set; }

        public override void Initialize(IConfigurationRoot settings, HashSet<string> settingsNames, IConfigurationRoot serverWideSettings, HashSet<string> serverWideSettingsNames, ResourceType type, string resourceName)
        {
            base.Initialize(settings, settingsNames, serverWideSettings, serverWideSettingsNames, type, resourceName);

            if (type != ResourceType.Server)
                return;

            ValidateLocalRootPath();
            ValidateAllowedDestinations();
            ValidateAllowedRegions();
        }

        internal static readonly HashSet<string> _allDestinations =
            new HashSet<string>(Enum.GetValues(typeof(PeriodicBackupConfiguration.BackupDestination))
                .Cast<PeriodicBackupConfiguration.BackupDestination>().Select(x => x.ToString()), StringComparer.OrdinalIgnoreCase);

        private const string _noneDestination = nameof(PeriodicBackupConfiguration.BackupDestination.None);

        private void ValidateLocalRootPath()
        {
            if (LocalRootPath == null)
                return;

            var directoryInfo = new DirectoryInfo(LocalRootPath.FullPath);
            if (directoryInfo.Exists == false)
            {
                throw new ArgumentException($"The backup path '{LocalRootPath.FullPath}' defined in the configuration under '{RavenConfiguration.GetKey(x => x.Backup.LocalRootPath)}' doesn't exist.");
            }
        }

        internal void ValidateAllowedDestinations()
        {
            if (AllowedDestinations == null)
                return;

            if (AllowedDestinations.Contains(_noneDestination, StringComparer.OrdinalIgnoreCase))
            {
                if (AllowedDestinations.Length > 1)
                    throw new ArgumentException($"If you specify \"None\" under '{RavenConfiguration.GetKey(x => x.Backup.AllowedDestinations)}' then it must be the only value.");

                return;
            }

            foreach (var dest in AllowedDestinations)
            {
                if (_allDestinations.Contains(dest))
                    continue;

                throw new ArgumentException($"The destination '{dest}' defined in the configuration under '{RavenConfiguration.GetKey(x => x.Backup.AllowedDestinations)}' is unknown. Make sure to use the following destinations: {string.Join(", ", _allDestinations)}.");
            }
        }

        private void ValidateAllowedRegions()
        {
            if (AllowedAwsRegions?.Length < 1)
                throw new ArgumentException($"The configuration value '{RavenConfiguration.GetKey(x => x.Backup.AllowedAwsRegions)}' cannot be empty. Either specify at least one allowed region or remove the configuration entry completely to allow all regions.");
        }

        public void AssertRegionAllowed(string region)
        {
            if (AllowedAwsRegions == null)
                return;

            if (AllowedAwsRegions.Contains(region))
                return;

            throw new ArgumentException($"The selected AWS region '{region}' is not allowed for backup in this RavenDB server. Contact the administrator for more information. Allowed regions: {string.Join(", ", AllowedAwsRegions)}");
        }

        public void AssertDestinationAllowed(string dest)
        {
            if (AllowedDestinations == null)
                return;

            if (AllowedDestinations.Contains(_noneDestination, StringComparer.OrdinalIgnoreCase))
                throw new ArgumentException("Backups are not allowed in this RavenDB server. Contact the administrator for more information.");

            if (AllowedDestinations.Contains(dest, StringComparer.OrdinalIgnoreCase))
                return;

            throw new ArgumentException($"The selected backup destination '{dest}' is not allowed in this RavenDB server. Contact the administrator for more information. Allowed backup destinations: {string.Join(", ", AllowedDestinations)}");
        }
    }
}

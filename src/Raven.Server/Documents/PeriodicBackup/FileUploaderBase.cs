using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using Raven.Client;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Extensions;
using Raven.Server.Config;
using Raven.Server.Config.Settings;
using Raven.Server.Documents.PeriodicBackup.Aws;
using Raven.Server.Documents.PeriodicBackup.Azure;
using Raven.Server.Documents.PeriodicBackup.GoogleCloud;
using Raven.Server.Documents.PeriodicBackup.Retention;
using Raven.Server.ServerWide;
using Sparrow.Server.Logging;

namespace Raven.Server.Documents.PeriodicBackup;

public abstract class FileUploaderBase : FileUploaderDownloaderBase
{
    protected readonly bool _isFullBackup;
    protected readonly Action<IOperationProgress> _onProgress;
    protected readonly RetentionPolicyBaseParameters _retentionPolicyParameters;
    protected readonly BackupResult _backupResult;
    protected readonly RavenLogger _logger;

    protected const string AzureName = "Azure";
    protected const string S3Name = "S3";
    protected const string GlacierName = "Glacier";
    protected const string GoogleCloudName = "Google Cloud";
    protected const string FtpName = "FTP";

    protected FileUploaderBase(UploaderSettings settings, RetentionPolicyBaseParameters retentionPolicyParameters, RavenLogger logger, BackupResult backupResult, Action<IOperationProgress> onProgress, OperationCancelToken taskCancelToken) : base(settings, taskCancelToken)
    {
        _onProgress = onProgress;
        _backupResult = backupResult;
        _retentionPolicyParameters = retentionPolicyParameters;
        _isFullBackup = retentionPolicyParameters?.IsFullBackup ?? false;
        _logger = logger;
    }

    protected void AddInfo(string message)
    {
        _backupResult.AddInfo(message);
        _onProgress.Invoke(_backupResult.Progress);
    }

    protected void DeleteFromS3(S3Settings settings)
    {
        using (var client = new RavenAwsS3Client(settings, _settings.Configuration, progress: null, TaskCancelToken.Token))
        {
            var key = CombinePathAndKey(settings.RemoteFolderName);
            client.DeleteObject(key);

            if (_logger.IsInfoEnabled)
                _logger.Info($"{ReportDeletion(S3Name)} bucket named: {settings.BucketName}, with key: {key}");
        }
    }

    protected void DeleteFromAzure(AzureSettings settings)
    {
        using (var client = RavenAzureClient.Create(settings, _settings.Configuration, progress: null, TaskCancelToken.Token))
        {
            var key = CombinePathAndKey(settings.RemoteFolderName);
            client.DeleteBlobs(new List<string> { key });

            if (_logger.IsInfoEnabled)
                _logger.Info($"{ReportDeletion(AzureName)} container: {settings.StorageContainer}, with key: {key}");
        }
    }

    protected void DeleteFromGoogleCloud(GoogleCloudSettings settings)
    {
        using (var client = new RavenGoogleCloudClient(settings, _settings.Configuration, progress: null, TaskCancelToken.Token))
        {
            var key = CombinePathAndKey(settings.RemoteFolderName);
            client.DeleteObject(key);

            if (_logger.IsInfoEnabled)
                _logger.Info($"{ReportDeletion(GoogleCloudName)} storage bucket: {settings.BucketName}");
        }
    }
    protected async Task<IDictionary<string, string>> GetObjectMetadataFromS3Async(S3Settings settings, string folderName, string fileName)
    {
        using (var client = new RavenAwsS3Client(settings, _settings.Configuration, progress: null, TaskCancelToken.Token))
        {
            var key = CombinePathAndKey(settings.RemoteFolderName, folderName, fileName);
            return await client.GetObjectMetadataAsync(key);
        }
    }

    protected async Task<IDictionary<string, string>> GetObjectMetadataFromAzureAsync(AzureSettings settings, string folderName, string fileName)
    {
        using (IRavenAzureClient client = RavenAzureClient.Create(settings, _settings.Configuration, progress: null, TaskCancelToken.Token))
        {
            var key = CombinePathAndKey(settings.RemoteFolderName, folderName, fileName);
            return await client.GetObjectMetadataAsync(key);
        }
    }

    protected async Task<long?> GetObjectSizeS3Async(string folderName, string objKeyName)
    {
        IDictionary<string, string> metadata = await GetObjectMetadataFromS3Async(_settings.S3Settings, folderName, objKeyName);
        return GetObjectSizeFromMetadataInternal(metadata);
    }

    protected async Task<long?> GetObjectSizeAzureAsync(string folderName, string objKeyName)
    {
        IDictionary<string, string> metadata = await GetObjectMetadataFromAzureAsync(_settings.AzureSettings, folderName, objKeyName);
        return GetObjectSizeFromMetadataInternal(metadata);
    }

    private long? GetObjectSizeFromMetadataInternal(IDictionary<string, string> metadata)
    {
        if (metadata != null && metadata.TryGetValue(Constants.Headers.ContentLength, out var contentLengthStr) &&
            long.TryParse(contentLengthStr, out var cloudSize))
        {
            return cloudSize;
        }

        return null;
    }

    private string ReportDeletion(string name)
    {
        return $"Successfully deleted backup file '{_settings.FileName}' to {name}";
    }

    public static BackupResult GenerateUploadResult()
    {
        return new BackupResult
        {
            // Skipped will be set later, if needed
            S3Backup = new UploadToS3
            {
                Skipped = true
            },
            AzureBackup = new UploadToAzure
            {
                Skipped = true
            },
            GoogleCloudBackup = new UploadToGoogleCloud
            {
                Skipped = true
            },
            GlacierBackup = new UploadToGlacier
            {
                Skipped = true
            },
            FtpBackup = new UploadToFtp
            {
                Skipped = true
            }
        };
    }

    protected static string GetUploadError(string targetName)
    {
        return $"Failed to upload the backup file to {targetName}.";
    }

    protected Exception GetCanceledOrTimeoutException(Exception e, string error, BackupSettings settings)
    {
        var extracted = e.ExtractSingleInnerException();
        // shutting down or HttpClient timeout
        if (IsCanceledOrTimeout(extracted) == false)
            return null;

        if (TaskCancelToken.Token.IsCancellationRequested)
            return extracted as OperationCanceledException ?? new OperationCanceledException("Backup was canceled.", e);

        var usesCloudStorageOperationTimeout = settings switch
        {
            S3Settings or GlacierSettings or GoogleCloudSettings => true,
            AzureSettings => _settings.Configuration.AzureLegacy == false,
            _ => false
        };

        var timeout = _settings.Configuration.CloudStorageOperationTimeout;
        if (usesCloudStorageOperationTimeout == false || timeout.AsTimeSpan == TimeSpan.MaxValue)
            return new TimeoutException(error, e);

        return new TimeoutException($"{error} A request timed out after {timeout.GetValue(TimeUnit.Minutes)} min ('{RavenConfiguration.GetKey(x => x.Backup.CloudStorageOperationTimeout)}').", e);
    }

    private static bool IsCanceledOrTimeout(Exception e)
    {
        if (e is AggregateException aggregateException)
        {
            var innerExceptions = aggregateException.Flatten().InnerExceptions;

            return innerExceptions.Count > 0 && innerExceptions.All(x => x is OperationCanceledException or TimeoutException);
        }

        return e is OperationCanceledException or TimeoutException;
    }
}

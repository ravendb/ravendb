using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Net;
using Google;
using Raven.Server.Documents.PeriodicBackup.GoogleCloud;
using Constants = Raven.Client.Constants;

namespace Raven.Server.Documents.PeriodicBackup.Retention
{
    public sealed class GoogleCloudRetentionPolicyRunner : RetentionPolicyRunnerBase
    {
        private readonly RavenGoogleCloudClient _client;

        protected override string Name => "Google Cloud";

        private const string Delimiter = "/";

        private string _folderPageToken;

        public GoogleCloudRetentionPolicyRunner(RetentionPolicyBaseParameters parameters, RavenGoogleCloudClient client)
            : base(parameters)
        {
            _client = client;
        }

        protected override GetFoldersResult GetSortedFolders()
        {
            // must match the key prefix built by FileUploaderDownloaderBase.CombinePathAndKey
            var remoteFolderName = _client.RemoteFolderName?.TrimEnd('/');
            var prefix = string.IsNullOrWhiteSpace(remoteFolderName) ? string.Empty : $"{remoteFolderName}{Delimiter}";

            var result = _client.ListObjectsPage(prefix, Delimiter, pageToken: _folderPageToken);
            _folderPageToken = result.NextPageToken;

            return new GetFoldersResult
            {
                // prefixes are returned in lexicographical order
                List = result.Folders,
                HasMore = result.NextPageToken != null
            };
        }

        protected override string GetFolderName(string folderPath)
        {
            return folderPath.Substring(0, folderPath.Length - 1);
        }

        protected override GetBackupFolderFilesResult GetBackupFilesInFolder(string folder, DateTime startDateOfRetentionRange)
        {
            // backups are ordered in lexicographical order
            // a folder created manually (e.g. in the Cloud Console) has a placeholder object named "{folder}/",
            // which appears before the first file
            var files = _client.ListObjectsPage(folder, pageSize: 2);
            var firstFile = files.Files.FirstOrDefault(x => x.EndsWith(Delimiter, StringComparison.Ordinal) == false);
            if (firstFile == null)
                return null; // folder is empty

            var backupFiles = new GetBackupFolderFilesResult
            {
                FirstFile = firstFile
            };

            var startOffset = $"{folder}{startDateOfRetentionRange.ToString(BackupTask.DateTimeFormat, CultureInfo.InvariantCulture)}{Constants.Documents.PeriodicBackup.IncrementalBackupExtension}";
            files = _client.ListObjectsPage(folder, pageSize: 1, startOffset: startOffset);

            backupFiles.LastFile = files.Files.LastOrDefault();

            return backupFiles;
        }

        protected override void DeleteFolders(List<string> folders)
        {
            // Google Cloud Storage has no multi-object delete, objects are deleted one by one
            foreach (var folder in folders)
            {
                string pageToken = null;

                do
                {
                    var objects = _client.ListObjectsPage(folder, pageToken: pageToken);

                    foreach (var file in objects.Files)
                    {
                        CancellationToken.ThrowIfCancellationRequested();

                        try
                        {
                            _client.DeleteObject(file);
                        }
                        catch (GoogleApiException e) when (e.HttpStatusCode == HttpStatusCode.NotFound)
                        {
                            // already deleted
                        }
                    }

                    pageToken = objects.NextPageToken;

                    CancellationToken.ThrowIfCancellationRequested();

                } while (pageToken != null);
            }
        }
    }
}

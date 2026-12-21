using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Google.Api.Gax;
using Google.Apis.Auth.OAuth2;
using Google.Apis.Storage.v1.Data;
using Google.Apis.Upload;
using Google.Cloud.Storage.V1;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server.Documents.PeriodicBackup.DirectUpload;
using Sparrow;
using Sparrow.Server.Utils;
using Object = Google.Apis.Storage.v1.Data.Object;
using Size = Sparrow.Size;

namespace Raven.Server.Documents.PeriodicBackup.GoogleCloud
{
    public sealed class RavenGoogleCloudClient : IDirectUploader
    {
        private static readonly Size DownloadChunkSize = new Size(1, SizeUnit.Megabytes);

        // small parts are enough: the uploader only copies them into its pipe
        internal static readonly Size DirectUploadPartSize = new Size(4, SizeUnit.Megabytes);

        // a multiple of 256 KiB; 16 MiB was ~28% faster than the SDK's default of 10 MiB
        private static readonly Size DefaultUploadChunkSize = new Size(16, SizeUnit.Megabytes);

        private int UploadChunkSizeInBytes => (int)(_forTestingPurposes?.UploadChunkSize ?? DefaultUploadChunkSize).GetValue(SizeUnit.Bytes);

        private readonly StorageClient _client;
        private readonly string _projectId;
        private readonly CancellationToken CancellationToken;
        private readonly string _bucketName;
        private readonly Progress _progress;

        private const string ProjectIdPropertyName = "project_id";

        private static readonly JsonDocumentOptions CredentialsReadOptions = new()
        {
            CommentHandling = JsonCommentHandling.Skip,
            AllowTrailingCommas = true
        };

        public RavenGoogleCloudClient(GoogleCloudSettings settings, Config.Categories.BackupConfiguration configuration, Progress progress = null, CancellationToken? cancellationToken = null)
        {
            if (settings == null)
                throw new ArgumentNullException(nameof(settings));
            if (configuration == null)
                throw new ArgumentNullException(nameof(configuration));

            if (string.IsNullOrWhiteSpace(settings.BucketName))
                throw new ArgumentException("Google Cloud Bucket name cannot be null or empty");

            if (string.IsNullOrWhiteSpace(settings.GoogleCredentialsJson))
                throw new ArgumentException("Google Credentials JSON cannot be null or empty");
            try
            {
                _client = StorageClient.Create(CredentialFactory.FromJson<ServiceAccountCredential>(settings.GoogleCredentialsJson).ToGoogleCredential());
                _client.Service.HttpClient.Timeout = configuration.CloudStorageOperationTimeout.AsTimeSpan;
            }
            catch (Exception e)
            {
                throw new ArgumentException("Wrong format for Google Credentials.", e);
            }

            _projectId = ReadProjectId(settings.GoogleCredentialsJson);
            _bucketName = settings.BucketName;
            CancellationToken = cancellationToken ?? CancellationToken.None;

            _progress = progress;
        }

        internal static string ReadProjectId(string credentialsJson)
        {
            using (JsonDocument credentials = JsonDocument.Parse(credentialsJson, CredentialsReadOptions))
            {
                JsonElement? projectId = null;
                foreach (JsonProperty property in credentials.RootElement.EnumerateObject())
                {
                    if (string.Equals(property.Name, ProjectIdPropertyName, StringComparison.Ordinal))
                    {
                        projectId = property.Value;
                        break;
                    }

                    if (projectId == null && string.Equals(property.Name, ProjectIdPropertyName, StringComparison.OrdinalIgnoreCase))
                        projectId = property.Value;
                }

                if (projectId is not { } value || value.ValueKind == JsonValueKind.Null)
                    return null;

                return value.ToString();
            }
        }

        public Object UploadObject(string fileName, Stream stream, Dictionary<string, string> metadata = null)
        {
            return _client.UploadObject(
                new Object { Bucket = _bucketName, Name = fileName, ContentType = "application/octet-stream", Metadata = metadata }, stream,
                CreateUploadOptions(UploadChunkSizeInBytes),
                progress: new Progress<IUploadProgress>(p =>
                {
                    if (_progress == null)
                        return;

                    switch (p.Status)
                    {
                        case UploadStatus.Starting:
                        case UploadStatus.NotStarted:
                            _progress.UploadProgress.ChangeState(UploadState.PendingUpload);
                            break;
                        case UploadStatus.Completed:
                            _progress.UploadProgress.ChangeState(UploadState.Done);
                            break;
                        case UploadStatus.Uploading:
                            _progress.UploadProgress.ChangeState(UploadState.Uploading);
                            break;
                    }

                    _progress.UploadProgress.UploadedInBytes = p.BytesSent;
                    _progress.OnUploadProgress();
                }));
        }

        public Task<Object> UploadObjectAsync(string fileName, Stream stream, Dictionary<string, string> metadata = null)
        {
            return _client.UploadObjectAsync(
                new Object { Bucket = _bucketName, Name = fileName, ContentType = "application/octet-stream", Metadata = metadata }, stream,
                CreateUploadOptions(UploadChunkSizeInBytes),
                cancellationToken: CancellationToken,
                progress: new Progress<IUploadProgress>(p =>
                {
                    if (_progress == null)
                        return;

                    switch (p.Status)
                    {
                        case UploadStatus.Starting:
                        case UploadStatus.NotStarted:
                            _progress.UploadProgress.ChangeState(UploadState.PendingUpload);
                            break;
                        case UploadStatus.Completed:
                            _progress.UploadProgress.ChangeState(UploadState.Done);
                            break;
                        case UploadStatus.Uploading:
                            _progress.UploadProgress.ChangeState(UploadState.Uploading);
                            break;
                    }

                    _progress.UploadProgress.UploadedInBytes = p.BytesSent;
                    _progress.OnUploadProgress();
                }));
        }

        internal static UploadObjectOptions CreateUploadOptions(int chunkSize)
        {
            return new UploadObjectOptions
            {
                ChunkSize = chunkSize,
                // the SDK default, set explicitly so it can't change under us
                UploadValidationMode = UploadValidationMode.RejectAndThrow
            };
        }

        public IMultiPartUploader GetUploader(string key, Dictionary<string, string> metadata)
        {
            return new GoogleCloudMultiPartUploader(_client, _bucketName, key, metadata, UploadChunkSizeInBytes, _progress, CancellationToken);
        }

        public Stream DownloadObject(string fileName)
        {
            var stream = new EchoStream(maxQueueDepth: 32)
            {
                ReadTimeout = (int)TimeSpan.FromSeconds(100).TotalMilliseconds
            };

            stream.TaskToWatch(_client.DownloadObjectAsync(
               _bucketName,
               fileName,
               destination: stream,
               new DownloadObjectOptions
               {
                   ChunkSize = (int)DownloadChunkSize.GetValue(SizeUnit.Bytes)
               },
               cancellationToken: CancellationToken));

            return stream;
        }

        public Task<Object> GetObjectAsync(string fileName)
        {
            return _client.GetObjectAsync(
                _bucketName,
                fileName,
                cancellationToken: CancellationToken
            );
        }

        public async Task<Size> GetObjectSizeAsync(string fileName)
        {
            var obj = await GetObjectAsync(fileName);
            if (obj.Size == null)
                throw new InvalidOperationException("Size isn't available");

            return new Size((long)obj.Size.Value, SizeUnit.Bytes);
        }

        public Task DeleteObjectAsync(string fileName)
        {
            return _client.DeleteObjectAsync(
                _bucketName,
                fileName,
                null,
                CancellationToken
            );
        }

        public void DeleteObject(string fileName)
        {
            _client.DeleteObject(
                _bucketName,
                fileName
            );
        }

        public PagedEnumerable<Buckets, Bucket> ListBuckets()
        {
            if (_projectId == null)
                throw new ArgumentException($"Project Id was not found in Google credentials json, " +
                                            $"please make sure that '{ProjectIdPropertyName}' is part of the credentials");

            return _client.ListBuckets(_projectId);
        }

        public async Task<List<Object>> ListObjectsAsync(string prefix = null, string delimiter = null)
        {
            var option = new ListObjectsOptions
            {
                Delimiter = delimiter
            };

            var results = new List<Object>();
            await foreach (var result in _client.ListObjectsAsync(_bucketName, prefix, options: delimiter == null ? null : option).WithCancellation(CancellationToken))
                results.Add(result);

            return results;
        }

        public async Task TestConnection()
        {
            try
            {
                await _client.GetBucketAsync(_bucketName, cancellationToken: CancellationToken);

                if (await _client.TestBucketIamPermissionsAsync(_bucketName, new[] { "storage.objects.create" }, cancellationToken: CancellationToken) == null)
                {
                    throw new InvalidOperationException(
                        $"Can't create an object in bucket '{_bucketName}', " +
                        $"The permission 'storage.objects.create' is missing");
                }
            }
            catch (Google.GoogleApiException e)
                when (e.Error.Code == 403)
            {
                throw new InvalidOperationException($"Google credentials json does not have access to project {_projectId ?? "N/A"}", e);
            }
            catch (Google.GoogleApiException e)
                when (e.Error.Code == 404)
            {
                throw new InvalidOperationException($"Bucket {_bucketName} not found", e);
            }
        }

        public async Task<IDictionary<string, string>> GetObjectMetadataAsync(string key)
        {
            try
            {
                var obj = await _client.GetObjectAsync(
                        _bucketName,
                        key,
                        cancellationToken: CancellationToken
                    );

                if (obj == null)
                    return null;

                var metadata = new Dictionary<string, string>();
                if (obj.Metadata != null)
                {
                    foreach (var kvp in obj.Metadata)
                    {
                        metadata[kvp.Key] = kvp.Value;
                    }
                }

                // Optionally include standard properties as metadata
                if (string.IsNullOrEmpty(obj.ContentType) == false)
                    metadata["ContentType"] = obj.ContentType;
                if (obj.Size != null)
                    metadata["ContentLength"] = obj.Size.ToString();

                return metadata;
            }
            catch (Google.GoogleApiException e)
                when (e.Error.Code == 403)
            {
                throw new InvalidOperationException($"Google credentials json does not have access to project {_projectId ?? "N/A"}", e);
            }
            catch (Google.GoogleApiException e) 
                when (e.HttpStatusCode == System.Net.HttpStatusCode.NotFound)
            {
                return null;
            }
        }

        public void Dispose()
        {
            _client?.Dispose();
        }

        private TestingStuff _forTestingPurposes;

        internal TestingStuff ForTestingPurposesOnly()
        {
            if (_forTestingPurposes != null)
                return _forTestingPurposes;

            return _forTestingPurposes = new TestingStuff();
        }

        internal sealed class TestingStuff
        {
            internal Size? UploadChunkSize;
        }
    }
}

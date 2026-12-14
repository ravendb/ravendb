using System;
using System.Collections.Generic;
using System.IO;
using System.IO.Pipelines;
using System.Threading;
using System.Threading.Tasks;
using Google.Apis.Upload;
using Google.Cloud.Storage.V1;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Util;
using Object = Google.Apis.Storage.v1.Data.Object;

namespace Raven.Server.Documents.PeriodicBackup.DirectUpload;

/// <summary>
/// Streams the parts through a single resumable upload: they are written into a pipe that the SDK upload reads from.
/// </summary>
public sealed class GoogleCloudMultiPartUploader : IMultiPartUploader
{
    private const string ContentType = "application/octet-stream";
    // below the large object heap threshold (85,000 bytes)
    private const int WriteBufferSizeHint = 64 * 1024;

    private readonly StorageClient _client;
    private readonly string _bucketName;
    private readonly string _key;
    private readonly Dictionary<string, string> _metadata;
    private readonly int _chunkSize;
    private readonly Progress _progress;
    private readonly CancellationToken _cancellationToken;
    private readonly object _progressLock = new();

    private bool _aborted;
    private Pipe _pipe;
    private CancellationTokenSource _uploadCts;
    private Task _uploadTask;
    private Task _partTask;

    public GoogleCloudMultiPartUploader(StorageClient client, string bucketName, string key, Dictionary<string, string> metadata, int chunkSize,
        Progress progress, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(client);

        if (chunkSize <= 0 || chunkSize % UploadObjectOptions.MinimumChunkSize != 0)
            throw new ArgumentOutOfRangeException(nameof(chunkSize), chunkSize,
                $"The chunk size must be a positive multiple of {UploadObjectOptions.MinimumChunkSize} bytes");

        _client = client;
        _bucketName = bucketName;
        _key = key;
        _metadata = metadata;
        _chunkSize = chunkSize;
        _progress = progress;
        _cancellationToken = cancellationToken;
    }

    public void Initialize()
    {
        if (_uploadTask != null)
            throw new InvalidOperationException("The upload was already initialized");

        _uploadCts = CancellationTokenSource.CreateLinkedTokenSource(_cancellationToken);
        _pipe = new Pipe(new PipeOptions(
            pauseWriterThreshold: _chunkSize,
            resumeWriterThreshold: _chunkSize / 2,
            useSynchronizationContext: false));

        // outside of the backup's synchronization context (RavenDB-26903)
        _uploadTask = Task.Run(UploadAsync);
    }

    public Task InitializeAsync()
    {
        Initialize();
        return Task.CompletedTask;
    }

    private async Task UploadAsync()
    {
        var reader = _pipe.Reader;

        try
        {
            await using (var source = reader.AsStream(leaveOpen: true))
            {
                await _client.UploadObjectAsync(
                    new Object
                    {
                        Bucket = _bucketName,
                        Name = _key,
                        ContentType = ContentType,
                        Metadata = _metadata
                    },
                    source,
                    new UploadObjectOptions
                    {
                        ChunkSize = _chunkSize,
                        UploadValidationMode = UploadValidationMode.RejectAndThrow
                    },
                    _uploadCts.Token,
                    new UploadProgressReporter(this)).ConfigureAwait(false);
            }
        }
        catch (Exception e)
        {
            await reader.CompleteAsync(e).ConfigureAwait(false);
            throw;
        }

        await reader.CompleteAsync().ConfigureAwait(false);
    }

    public void UploadPart(Stream stream)
    {
        AsyncHelpers.RunSync(() => UploadPartAsync(stream));
    }

    public Task UploadPartAsync(Stream stream)
    {
        return _partTask = UploadPartInternalAsync(stream);
    }

    private async Task UploadPartInternalAsync(Stream stream)
    {
        AssertInitialized();

        var token = _uploadCts.Token;

        if (_uploadTask.IsCompleted)
            await ThrowUploadEndedPrematurelyAsync().ConfigureAwait(false);

        var writer = _pipe.Writer;
        while (true)
        {
            var memory = writer.GetMemory(WriteBufferSizeHint);
            var read = await stream.ReadAsync(memory, token).ConfigureAwait(false);
            if (read == 0)
                break;

            writer.Advance(read);

            var result = await writer.FlushAsync(token).ConfigureAwait(false);
            if (result.IsCompleted || result.IsCanceled)
                await ThrowUploadEndedPrematurelyAsync().ConfigureAwait(false);
        }
    }

    public void CompleteUpload()
    {
        AsyncHelpers.RunSync(CompleteUploadAsync);
    }

    public async Task CompleteUploadAsync()
    {
        AssertInitialized();

        // a clean end of the stream makes the SDK create the object
        await _pipe.Writer.CompleteAsync().ConfigureAwait(false);
        await _uploadTask.ConfigureAwait(false);

        _uploadCts.Dispose();
    }

    public void Abort()
    {
        AsyncHelpers.RunSync(AbortAsync);
    }

    public async Task AbortAsync()
    {
        if (_uploadTask == null)
            return;

        lock (_progressLock)
        {
            _aborted = true;

            // a progress report might have overridden the Aborted state set by the DirectUploadStream
            _progress?.UploadProgress?.ChangeState(UploadState.Aborted);
        }

        if (_uploadTask.IsCompleted == false || _partTask is { IsCompleted: false })
            await _uploadCts.CancelAsync().ConfigureAwait(false);

        // the pipe writer isn't thread safe, so wait for the in-flight part before completing the pipe
        await IgnoreFailureAsync(_partTask).ConfigureAwait(false);

        // a clean end would create a truncated object
        await _pipe.Writer.CompleteAsync(new OperationCanceledException("The upload to Google Cloud was aborted")).ConfigureAwait(false);

        await IgnoreFailureAsync(_uploadTask).ConfigureAwait(false);

        _uploadCts.Dispose();
    }

    private static async Task IgnoreFailureAsync(Task task)
    {
        if (task == null)
            return;

        try
        {
            await task.ConfigureAwait(false);
        }
        catch
        {
            // ignored
        }
    }

    private async Task ThrowUploadEndedPrematurelyAsync()
    {
        // the reader completed first, so the upload failed - surface its error
        await _uploadTask.ConfigureAwait(false);

        throw new InvalidOperationException($"The upload of '{_key}' to Google Cloud bucket '{_bucketName}' has ended before all of the data was written");
    }

    private void AssertInitialized()
    {
        if (_uploadTask == null)
            throw new InvalidOperationException("You must call Initialize before uploading");
    }

    private void ReportProgress(IUploadProgress value)
    {
        if (_progress?.UploadProgress == null)
            return;

        if (value.Status != UploadStatus.Uploading && value.Status != UploadStatus.Completed)
            return;

        lock (_progressLock)
        {
            if (_aborted)
                return;

            _progress.UploadProgress.ChangeState(UploadState.Uploading);
            _progress.UploadProgress.SetUploaded(value.BytesSent);
        }

        _progress.OnUploadProgress?.Invoke();
    }

    // System.Progress<T> would post the callbacks to the current synchronization context
    private sealed class UploadProgressReporter : IProgress<IUploadProgress>
    {
        private readonly GoogleCloudMultiPartUploader _uploader;

        public UploadProgressReporter(GoogleCloudMultiPartUploader uploader)
        {
            _uploader = uploader;
        }

        public void Report(IUploadProgress value) => _uploader.ReportProgress(value);
    }
}

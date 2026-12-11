using System;
using System.IO;
using System.IO.Compression;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.IO;
using Raven.Client.Http;
using Sparrow;
using Sparrow.Json;
using Sparrow.Threading;
using Sparrow.Utils;

namespace Raven.Client.Documents.BulkInsert;

internal abstract class BulkInsertWriterBase : IAsyncDisposable
{
    protected int MaxSizeInBuffer = 1024 * 1024;

    private readonly CancellationToken _token;
    private readonly DisposeOnceAsync<SingleAttempt> _disposeOnce;

    private Task _asyncWrite;
    private MemoryStream _currentWriteStream;
    private MemoryStream _backgroundWriteStream;
    private JsonOperationContext.MemoryBuffer _memoryBuffer;
    private JsonOperationContext.MemoryBuffer _backgroundMemoryBuffer;
    private bool _isInitialWrite = true;
    private bool _isCompressionEnabled;

    internal DateTime LastFlushToStream { get; private set; }

    private Stream _requestBodyStream;
    private Stream _outputStream;

    internal readonly BulkInsertOperation.BulkInsertStreamExposerContent StreamExposer;

    protected BulkInsertWriterBase(JsonOperationContext ctx, CancellationToken token)
    {
        _token = token;
        StreamExposer = new BulkInsertOperation.BulkInsertStreamExposerContent();

        _currentWriteStream = RecyclableMemoryStreamFactory.GetRecyclableStream();
        _backgroundWriteStream = RecyclableMemoryStreamFactory.GetRecyclableStream();
        _asyncWrite = Task.CompletedTask;

        var returnMemoryBuffer = ctx.GetMemoryBuffer(out _memoryBuffer);
        var returnBackgroundMemoryBuffer = ctx.GetMemoryBuffer(out _backgroundMemoryBuffer);
        UpdateFlushTime();

        _disposeOnce = new DisposeOnceAsync<SingleAttempt>(async () =>
        {
            try
            {
                if (StreamExposer.IsDone)
                    return;

                try
                {
                    if (_requestBodyStream != null)
                    {
                        _currentWriteStream.WriteByte((byte)']');
                        _currentWriteStream.Flush();
                        await _asyncWrite.ConfigureAwait(false);

                        await WriteToStreamAsync(_currentWriteStream, _requestBodyStream, _memoryBuffer).ConfigureAwait(false);

                        // Must dispose the compression stream (e.g. GZipStream) to write
                        // final compression footer bytes. Without this, the compressed
                        // data is incomplete and the server cannot decompress it.
                        // On .NET Framework, GZipStream.Flush() is a no-op, so Dispose
                        // is the only way to finalize the compressed stream.
                        // Only dispose when compression is enabled — the compression
                        // streams are created with leaveOpen: true, so this finalizes
                        // the compressor without closing the underlying HTTP stream.
                        // Without compression, _requestBodyStream IS the HTTP stream,
                        // and disposing it would cause an ObjectDisposedException.
                        // We finalize the compression *before* flushing, so the closing ']' and the
                        // footer reach the server together. Flushing ']' first lets the server
                        // complete the request while we are still writing the footer (RavenDB-28216).
                        if (_isCompressionEnabled)
                        {
#if NETSTANDARD2_0
                            _requestBodyStream.Dispose();
#else
                            await _requestBodyStream.DisposeAsync().ConfigureAwait(false);
#endif
                        }

                        await _outputStream.FlushAsync(_token).ConfigureAwait(false);
                    }
                }
                finally
                {
                    StreamExposer.Done();
                }
            }
            finally
            {
                using (StreamExposer)
                using (_currentWriteStream)
                using (_backgroundWriteStream)
                using (returnMemoryBuffer)
                using (returnBackgroundMemoryBuffer)
                {
                }
            }
        });
    }

    public void Initialize()
    {
        OnCurrentWriteStreamSet(_currentWriteStream);
    }

    public virtual async Task<bool> FlushIfNeeded(bool force = false)
    {
        if (_currentWriteStream.Position > MaxSizeInBuffer || _asyncWrite.IsCompleted || force)
        {
            await _asyncWrite.ConfigureAwait(false);

            var tmp = _currentWriteStream;
            _currentWriteStream = _backgroundWriteStream;
            _backgroundWriteStream = tmp;
            _currentWriteStream.SetLength(0);

            OnCurrentWriteStreamSet(_currentWriteStream);

            var tmpBuffer = _memoryBuffer;
            _memoryBuffer = _backgroundMemoryBuffer;
            _backgroundMemoryBuffer = tmpBuffer;

            _asyncWrite = WriteToStreamAsync(tmp, _requestBodyStream, tmpBuffer, _isInitialWrite || force);
            _isInitialWrite = false;
            return _isInitialWrite || force;
        }

        return false;
    }

    private void UpdateFlushTime()
    {
        LastFlushToStream = DateTime.UtcNow;
    }

    protected virtual void OnCurrentWriteStreamSet(MemoryStream currentWriteStream)
    {

    }

    protected Task WriteToStreamAsync(Stream src, Stream dst)
    {
        return WriteToStreamAsync(src, dst, _memoryBuffer);
    }

    protected async Task WriteToRequestStreamAsync(Stream src)
    {
        await _asyncWrite.ConfigureAwait(false);
        await WriteToStreamAsync(src, _requestBodyStream, _memoryBuffer).ConfigureAwait(false);
    }
    
    private async Task WriteToStreamAsync(Stream src, Stream dst, JsonOperationContext.MemoryBuffer buffer, bool forceDstFlush = false)
    {
        src.Seek(0, SeekOrigin.Begin);

        while (true)
        {
            int bytesRead = await src.ReadAsync(buffer.Memory.Memory, _token).ConfigureAwait(false);

            if (bytesRead == 0)
                break;

            await dst.WriteAsync(buffer.Memory.Memory.Slice(0, bytesRead), _token).ConfigureAwait(false);

            if (forceDstFlush)
            {
                UpdateFlushTime();
                await dst.FlushAsync(_token).ConfigureAwait(false);
            }
        }
    }

    public async Task EnsureStreamAsync(HttpCompressionAlgorithm compressionAlgorithm, CompressionLevel compressionLevel)
    {
        var stream = await StreamExposer.OutputStream.ConfigureAwait(false);
        _outputStream = stream;

        if (compressionLevel != CompressionLevel.NoCompression)
        {
            _isCompressionEnabled = true;

            switch (compressionAlgorithm)
            {
                case HttpCompressionAlgorithm.Gzip:
                    stream = new GZipStream(stream, compressionLevel, leaveOpen: true);
                    break;
#if FEATURE_BROTLI_SUPPORT
                case HttpCompressionAlgorithm.Brotli:
                    stream = new BrotliStream(stream, compressionLevel, leaveOpen: true);
                    break;
#endif
#if FEATURE_ZSTD_SUPPORT
                case HttpCompressionAlgorithm.Zstd:
                    stream = ZstdStream.Compress(stream, compressionLevel, leaveOpen: true);
                    break;
#endif
                default:
                    throw new ArgumentOutOfRangeException(nameof(compressionAlgorithm), compressionAlgorithm, null);
            }
        }

        _requestBodyStream = stream;

        _currentWriteStream.WriteByte((byte)'[');
    }

    public virtual async ValueTask DisposeAsync()
    {
        await _disposeOnce.DisposeAsync().ConfigureAwait(false);
    }
}

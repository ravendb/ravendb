using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Net;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.Documents.BulkInsert;
using Raven.Client.Http;
using Raven.Client.ServerWide.Operations.Certificates;
using Sparrow.Threading;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_28216 : RavenTestBase
{
    public RavenDB_28216(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Core)]
    public async Task DisposeOnceAsync_SingleAttempt_SecondDispose_ShouldNotRunActionAgain()
    {
        var calls = 0;
        var disposeOnce = new DisposeOnceAsync<SingleAttempt>(() =>
        {
            Interlocked.Increment(ref calls);
            return Task.CompletedTask;
        });

        await disposeOnce.DisposeAsync();
        var secondCall = await Record.ExceptionAsync(() => disposeOnce.DisposeAsync());

        Assert.Null(secondCall);
        Assert.Equal(1, calls);
    }

    // Real HTTP/2 over TLS, nothing simulated except timing: every request body write is delayed a bit (a slow
    // client), then forwarded to the real HttpClient request stream. The server returns as soon as it parses ']'
    // and Kestrel resets the HTTP/2 stream, so a compression footer written after ']' was flushed is cancelled.
    [RavenTheory(RavenTestCategory.BulkInsert | RavenTestCategory.Certificates)]
    [InlineData(HttpCompressionAlgorithm.Zstd)]
    [InlineData(HttpCompressionAlgorithm.Gzip)]
    public async Task BulkInsert_OverHttp2_WithSlowClient_ShouldSendTheWholeRequestBody(HttpCompressionAlgorithm algorithm)
    {
        var dbName = GetDatabaseName();
        BulkInsertRequests requests = new();
        Assert.True(RequestsByDatabase.TryAdd(dbName, requests));
        try
        {
            await BulkInsertOverHttp2WithSlowClient(dbName, algorithm, requests);
        }
        finally
        {
            RequestsByDatabase.TryRemove(dbName, out _);
        }
    }

    private async Task BulkInsertOverHttp2WithSlowClient(string dbName, HttpCompressionAlgorithm algorithm, BulkInsertRequests requests)
    {
        var certificates = Certificates.SetupServerAuthentication();
        var adminCert = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate1.Value,
            new Dictionary<string, DatabaseAccess>(), SecurityClearance.ClusterAdmin);
        var userCert = Certificates.RegisterClientCertificate(certificates.ServerCertificateForCommunication.Value, certificates.ClientCertificate2.Value,
            new Dictionary<string, DatabaseAccess> { [dbName] = DatabaseAccess.ReadWrite });

        using var store = GetDocumentStore(new Options
        {
            AdminCertificate = adminCert,
            ClientCertificate = userCert,
            ModifyDatabaseName = _ => dbName,
            ModifyDocumentStore = s =>
            {
                s.Conventions.HttpVersion = HttpVersion.Version20;
                s.Conventions.HttpCompressionAlgorithm = algorithm;
                s.Conventions.HttpClientType = typeof(SlowClientHttpClient);
                s.Conventions.CreateHttpClient = handler => new SlowClientHttpClient(new DelayBulkInsertBodyWritesHandler(handler));
            }
        });

        const int iterations = 3;
        for (var i = 0; i < iterations; i++)
        {
            await using (var bulk = store.BulkInsert(new BulkInsertOptions { CompressionLevel = CompressionLevel.Fastest }))
            {
                for (var j = 0; j < 20; j++)
                    await bulk.StoreAsync(new User { Name = "user/" + j }, $"users/{i}/{j}");
            }
        }

        using (var session = store.OpenAsyncSession())
            Assert.Equal(iterations * 20, await session.Query<User>().Customize(x => x.WaitForNonStaleResults()).CountAsync());

        // every bulk insert went through the slow client, so the assertion below checked something
        Assert.Equal(iterations, Volatile.Read(ref requests.Count));
        Assert.Empty(requests.FailedWrites);
    }

    // The HttpClient, and the handler below with it, is cached process-wide by certificate and HttpClientType, and the cache
    // is cleared only when no other tests are running. So a test case can get the client an earlier case created: track each
    // case's bulk insert requests by database name, not in the handler instance.
    private static readonly ConcurrentDictionary<string, BulkInsertRequests> RequestsByDatabase = new(StringComparer.OrdinalIgnoreCase);

    private sealed class BulkInsertRequests
    {
        public readonly ConcurrentQueue<Exception> FailedWrites = new();
        public int Count;
    }

    private class User
    {
        public string Name { get; set; }
    }

    private sealed class SlowClientHttpClient : HttpClient
    {
        public SlowClientHttpClient(HttpMessageHandler handler) : base(handler)
        {
        }
    }

    private sealed class DelayBulkInsertBodyWritesHandler : DelegatingHandler
    {
        private const string DatabasesPrefix = "/databases/";
        private const string BulkInsertSuffix = "/bulk_insert";

        public DelayBulkInsertBodyWritesHandler(HttpMessageHandler inner) : base(inner)
        {
        }

        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Content != null &&
                TryGetBulkInsertDatabase(request.RequestUri!.AbsolutePath, out string database) &&
                RequestsByDatabase.TryGetValue(database, out BulkInsertRequests requests))
            {
                Interlocked.Increment(ref requests.Count);
                request.Content = new DelayWritesContent(request.Content, requests.FailedWrites);
            }

            return base.SendAsync(request, cancellationToken);
        }

        // bulk insert requests go to /databases/{database}/bulk_insert
        private static bool TryGetBulkInsertDatabase(string path, out string database)
        {
            database = null;

            if (path.Length <= DatabasesPrefix.Length + BulkInsertSuffix.Length ||
                path.StartsWith(DatabasesPrefix, StringComparison.OrdinalIgnoreCase) == false ||
                path.EndsWith(BulkInsertSuffix, StringComparison.OrdinalIgnoreCase) == false)
                return false;

            database = Uri.UnescapeDataString(path.Substring(DatabasesPrefix.Length, path.Length - DatabasesPrefix.Length - BulkInsertSuffix.Length));
            return true;
        }
    }

    private sealed class DelayWritesContent : HttpContent
    {
        private readonly HttpContent _inner;
        private readonly ConcurrentQueue<Exception> _failedWrites;

        public DelayWritesContent(HttpContent inner, ConcurrentQueue<Exception> failedWrites)
        {
            _inner = inner;
            _failedWrites = failedWrites;
            foreach (var header in inner.Headers)
                Headers.TryAddWithoutValidation(header.Key, header.Value);
        }

        protected override Task SerializeToStreamAsync(Stream stream, TransportContext context) => _inner.CopyToAsync(new DelayWritesStream(stream, _failedWrites));

        protected override bool TryComputeLength(out long length)
        {
            length = -1;
            return false;
        }
    }

    // A slow client: every request body write is delayed. Records the writes that failed.
    private sealed class DelayWritesStream : Stream
    {
        private static readonly TimeSpan Delay = TimeSpan.FromMilliseconds(300);

        private readonly Stream _inner;
        private readonly ConcurrentQueue<Exception> _failedWrites;

        public DelayWritesStream(Stream inner, ConcurrentQueue<Exception> failedWrites)
        {
            _inner = inner;
            _failedWrites = failedWrites;
        }

        public override void Write(byte[] buffer, int offset, int count)
        {
            Thread.Sleep(Delay);
            try
            {
                _inner.Write(buffer, offset, count);
            }
            catch (Exception e)
            {
                _failedWrites.Enqueue(e);
                throw;
            }
        }

        public override void Write(ReadOnlySpan<byte> buffer) => Write(buffer.ToArray(), 0, buffer.Length);

        public override async ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
        {
            await Task.Delay(Delay, cancellationToken);
            try
            {
                await _inner.WriteAsync(buffer, cancellationToken);
            }
            catch (Exception e)
            {
                _failedWrites.Enqueue(e);
                throw;
            }
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
            WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

        public override void Flush() => _inner.Flush();

        public override Task FlushAsync(CancellationToken cancellationToken) => _inner.FlushAsync(cancellationToken);

        public override bool CanRead => false;
        public override bool CanSeek => false;
        public override bool CanWrite => true;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
    }
}

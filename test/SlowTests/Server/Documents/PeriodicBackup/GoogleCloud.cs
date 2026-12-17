using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Raven.Server.Documents.PeriodicBackup.GoogleCloud;
using Sparrow;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents.PeriodicBackup
{
    public class GoogleStorage : CloudBackupTestBase
    {
        public GoogleStorage(ITestOutputHelper output) : base(output)
        {
        }

        [GoogleCloudRetryFact]
        public void list_buckets()
        {
            using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
            using (var client = new RavenGoogleCloudClient(GoogleCloudRetryFactAttribute.GoogleCloudSettings, DefaultConfiguration, cancellationToken: cts.Token))
            {
                var buckets = client.ListBuckets();
                foreach (var b in buckets)
                {
                    Assert.NotNull(b.Name);
                }
            }
        }

        [GoogleCloudRetryFact]
        public async Task uploading_objects()
        {
            var fileName = Guid.NewGuid().ToString();
            using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
            using (var client = new RavenGoogleCloudClient(GoogleCloudRetryFactAttribute.GoogleCloudSettings, DefaultConfiguration, cancellationToken: cts.Token))
            {
                try
                {
                    await client.UploadObjectAsync(
                        fileName,
                        new MemoryStream(Encoding.UTF8.GetBytes("123"))
                    );
                }

                finally
                {
                    await client.DeleteObjectAsync(fileName);
                }
            }
        }

        [GoogleCloudRetryFact]
        public async Task download_objects()
        {
            var fileName = Guid.NewGuid().ToString();
            using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
            using (var client = new RavenGoogleCloudClient(GoogleCloudRetryFactAttribute.GoogleCloudSettings, DefaultConfiguration, cancellationToken: cts.Token))
            {
                try
                {
                    await client.UploadObjectAsync(
                        fileName,
                        new MemoryStream(Encoding.UTF8.GetBytes("123"))
                    );

                    var stream = client.DownloadObject(fileName);
                    using (var sr = new StreamReader(stream))
                    {
                        Assert.Equal("123", sr.ReadToEnd());
                    }
                }

                finally
                {
                    await client.DeleteObjectAsync(fileName);
                }
            }
        }

        [GoogleCloudRetryFact]
        public async Task delete_objects()
        {
            var fileName = Guid.NewGuid().ToString();
            using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
            using (var client = new RavenGoogleCloudClient(GoogleCloudRetryFactAttribute.GoogleCloudSettings, DefaultConfiguration, cancellationToken: cts.Token))
            {
                await client.UploadObjectAsync(
                    fileName,
                    new MemoryStream(Encoding.UTF8.GetBytes("123"))
                );

                var fileExists = await WaitForValueAsync(() => IsFileNameInCloudObjects(client, fileName), true);
                Assert.True(fileExists);

                await client.DeleteObjectAsync(fileName);
                
                fileExists = await WaitForValueAsync(() => IsFileNameInCloudObjects(client, fileName), false);
                Assert.False(fileExists);
            }
        }

        [GoogleCloudRetryFact]
        public async Task list_objects_page_returns_folders_and_pages()
        {
            var root = $"{nameof(list_objects_page_returns_folders_and_pages)}-{Guid.NewGuid()}";
            var keys = new[] { $"{root}/a/1", $"{root}/a/2", $"{root}/b/1", $"{root}/c/1", $"{root}/file" };

            using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
            using (var client = new RavenGoogleCloudClient(GoogleCloudRetryFactAttribute.GoogleCloudSettings, DefaultConfiguration, cancellationToken: cts.Token))
            {
                try
                {
                    foreach (var key in keys)
                        await client.UploadObjectAsync(key, new MemoryStream(Encoding.UTF8.GetBytes("123")));

                    // folders, paged
                    var folders = new List<string>();
                    var files = new List<string>();
                    string pageToken = null;
                    var pages = 0;
                    do
                    {
                        var page = client.ListObjectsPage($"{root}/", "/", pageSize: 2, pageToken: pageToken);
                        folders.AddRange(page.Folders);
                        files.AddRange(page.Files);
                        pageToken = page.NextPageToken;
                        pages++;
                    } while (pageToken != null);

                    Assert.True(pages > 1, $"Expected more than one page, got {pages}");
                    Assert.Equal(new[] { $"{root}/a/", $"{root}/b/", $"{root}/c/" }, folders);
                    Assert.Equal(new[] { $"{root}/file" }, files);

                    // files in a folder, with a start offset
                    var inFolder = client.ListObjectsPage($"{root}/a/", pageSize: 1, startOffset: $"{root}/a/2");
                    Assert.Equal(new[] { $"{root}/a/2" }, inFolder.Files);
                    Assert.Null(inFolder.NextPageToken);
                }
                finally
                {
                    foreach (var key in keys)
                    {
                        try
                        {
                            await client.DeleteObjectAsync(key);
                        }
                        catch (Exception)
                        {
                            // ignored
                        }
                    }
                }
            }
        }

        private async Task<bool> IsFileNameInCloudObjects(RavenGoogleCloudClient client, string fileName)
        {
            var cloudObjects = await client.ListObjectsAsync();
            var containsFileName = cloudObjects?.Any(x => x.Name == fileName) ?? false;
            return containsFileName;
        }

        [GoogleCloudRetryFact]
        public async Task upload_object_with_metadata()
        {
            var fileName = Guid.NewGuid().ToString();
            using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
            using (var client = new RavenGoogleCloudClient(GoogleCloudRetryFactAttribute.GoogleCloudSettings, DefaultConfiguration, cancellationToken: cts.Token))
            {
                try
                {
                    await client.UploadObjectAsync(
                        fileName,
                        new MemoryStream(Encoding.UTF8.GetBytes("456")),
                        new Dictionary<string, string>
                        {
                            { "key1", "value1" },
                            { "key2", "value2" }
                        });
                    var obj = await client.GetObjectAsync(fileName);
                    Assert.Equal("value1", obj.Metadata["key1"]);
                    Assert.Equal("value2", obj.Metadata["key2"]);

                    var size = await client.GetObjectSizeAsync(fileName);
                    Assert.True(size.GetValue(SizeUnit.Bytes) > 0);
                }

                finally
                {
                    await client.DeleteObjectAsync(fileName);
                }
            }
        }

        [GoogleCloudRetryFact]
        public async Task list_objects()
        {
            var file1 = "file1.txt";
            var file2 = "folder1/file2.txt";
            using (var cts = new CancellationTokenSource(TimeSpan.FromMinutes(5)))
            using (var client = new RavenGoogleCloudClient(GoogleCloudRetryFactAttribute.GoogleCloudSettings, DefaultConfiguration, cancellationToken: cts.Token))
            {
                try
                {
                    // Upload some files
                    var content = Encoding.UTF8.GetBytes("hello, world");
                    await client.UploadObjectAsync(file1, new MemoryStream(content));
                    await client.UploadObjectAsync(file2, new MemoryStream(content));

                    var objects = await client.ListObjectsAsync();
                    Assert.Contains(objects, o => o.Name == file1);
                    Assert.Contains(objects, o => o.Name == file2);
                }

                finally
                {
                    await client.DeleteObjectAsync(file1);
                    await client.DeleteObjectAsync(file2);
                }
            }
        }
    }
}

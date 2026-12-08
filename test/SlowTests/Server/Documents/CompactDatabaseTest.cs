using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using FastTests;
using FastTests.Utils;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Queries;
using Raven.Client.ServerWide;
using Raven.Client.ServerWide.Operations;
using Raven.Server.Config;
using Raven.Tests.Core.Utils.Entities;
using SlowTests.Voron.Compaction;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Documents
{
    public class CompactDatabaseTest : RavenTestBase
    {
        public CompactDatabaseTest(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Core)]
        public async Task CanCompactDatabase()
        {
            var path = NewDataPath();
            using (var store = GetDocumentStore(new Options
            {
                Path = path
            }))
            {
                await store.Maintenance.SendAsync(new CreateSampleDataOperation(Raven.Client.Documents.Smuggler.DatabaseItemType.Documents | Raven.Client.Documents.Smuggler.DatabaseItemType.Indexes));

                // attachments that fill the documents data file, then deleted: compaction has most of the file to give back
                var attachment = new byte[4 * 1024 * 1024];
                var random = new Random(1);
                for (int i = 0; i < 64; i++)
                {
                    using (var session = store.OpenAsyncSession())
                    {
                        await session.StoreAsync(new AttachmentHolder(), $"holders/{i}");
                        random.NextBytes(attachment);
                        session.Advanced.Attachments.Store($"holders/{i}", "data", new MemoryStream(attachment));
                        await session.SaveChangesAsync();
                    }
                }

                for (int i = 0; i < 64; i++)
                {
                    using (var session = store.OpenAsyncSession())
                    {
                        session.Delete($"holders/{i}");
                        await session.SaveChangesAsync();
                    }
                }

                await Indexes.WaitForIndexingAsync(store);

                // only the documents data file: compaction reopens every environment, which applies their journals and grows their files
                var documentsDataFile = new FileInfo(Path.Combine(path, "Raven.voron"));
                var oldSize = documentsDataFile.Length;

                var compactOperation = await store.Maintenance.Server.SendAsync(new CompactDatabaseOperation(new CompactSettings
                {
                    DatabaseName = store.Database,
                    Documents = true,
                    Indexes = new[] { "Orders/ByCompany", "Orders/Totals" }
                }));
                await compactOperation.WaitForCompletionAsync(TimeSpan.FromSeconds(60));

                documentsDataFile.Refresh();
                var newSize = documentsDataFile.Length;

                // the reloaded database may grow the file to the next power of two, which is still a fraction of the size before
                Assert.True(oldSize >= 256 * 1024 * 1024, $"The attachments took the documents data file to only {oldSize:N0} bytes");
                Assert.True(newSize <= oldSize / 4, $"The documents data file was {oldSize:N0} bytes before the compaction and {newSize:N0} bytes after it");
            }
        }

        [RavenFact(RavenTestCategory.Core)]
        public async Task CanCompactDatabaseWithAttachment()
        {
            var path = NewDataPath();
            using (var store = GetDocumentStore(new Options
            {
                Path = path
            }))
            {
                var buffer = new byte[16 * 1024 * 1024];
                new Random().NextBytes(buffer);

                using (var session = store.OpenSession())
                using (var fileStream = new MemoryStream(buffer))
                {
                    var user = new User
                    {
                        Name = "Iftah"
                    };
                    session.Store(user, "users/1");
                    session.Advanced.Attachments.Store(user, "randomFile.txt", fileStream);
                    session.SaveChanges();
                }

                using (var session = store.OpenSession())
                {
                    session.Advanced.Attachments.Delete("users/1", "randomFile.txt");
                    session.SaveChanges();
                }

                // the attachment must be in the data file before we measure it, not only in the journal
                var database = await GetDatabase(store.Database);
                database.DocumentsStorage.Environment.Journal.Applicator.ApplyLogsToDataFile(CancellationToken.None, TimeSpan.FromSeconds(30));

                var dataFile = Path.Combine(path, "Raven.voron");
                var oldSize = new FileInfo(dataFile).Length;
                var before = ListFiles(path);

                var operation = await store.Maintenance.Server.SendAsync(new CompactDatabaseOperation(new CompactSettings
                {
                    DatabaseName = store.Database,
                    Documents = true
                }));
                await operation.WaitForCompletionAsync(TimeSpan.FromSeconds(60));

                var newSize = new FileInfo(dataFile).Length;

                Assert.True(oldSize > newSize, $"Before:{Environment.NewLine}{before}{Environment.NewLine}After:{Environment.NewLine}{ListFiles(path)}");
            }

        }

        [RavenFact(RavenTestCategory.Core)]
        public async Task CanCompactDatabaseWithTxThatSurpassedMaxScratchBufferSize()
        {
            var path = NewDataPath();
            using (var store = GetDocumentStore(new Options
            {
                Path = path,
                ModifyDatabaseRecord = x => x.Settings[RavenConfiguration.GetKey(k => k.Storage.MaxScratchBufferSize)] = "1"
            }))
            {
                await RevisionsHelper.SetupRevisionsAsync(store);
                var buffer = new byte[16 * 1024];

                for (int i = 0; i < 32; i++)
                {
                    new Random().NextBytes(buffer);
                    using (var session = store.OpenSession())
                    using (var fileStream = new MemoryStream(buffer))
                    {
                        var user = new User
                        {
                            Name = "EGR"
                        };
                        session.Store(user, "users/1");
                        session.Advanced.Attachments.Store(user, $"randomFile_{i}.txt", fileStream);
                        session.SaveChanges();
                    }
                }

                for (int i = 0; i < 64; i++)
                {
                    using (var session = store.OpenSession())
                    {
                       var u =  session.Load<User>("users/1");
                       u.Age = i;
                       session.SaveChanges();
                    }
                }

                for (int i = 0; i < 32; i++)
                {
                    using (var session = store.OpenSession())
                    {
                        session.Advanced.Attachments.Delete("users/1", $"randomFile_{i}.txt");
                        session.SaveChanges();
                    }
                }

                var oldSize = StorageCompactionTestsSlow.GetDirSize(new DirectoryInfo(path));

                var operation = await store.Maintenance.Server.SendAsync(new CompactDatabaseOperation(new CompactSettings
                {
                    DatabaseName = store.Database,
                    Documents = true
                }));
                await operation.WaitForCompletionAsync(TimeSpan.FromSeconds(60));

                var newSize = StorageCompactionTestsSlow.GetDirSize(new DirectoryInfo(path));

                Assert.True(oldSize > newSize);
            }
        }

        private static string ListFiles(string path) =>
            string.Join(Environment.NewLine, new DirectoryInfo(path).GetFiles("*", SearchOption.AllDirectories)
                .Select(f => $"{Path.GetRelativePath(path, f.FullName)} {f.Length:N0}"));

        private class AttachmentHolder
        {
        }
    }
}

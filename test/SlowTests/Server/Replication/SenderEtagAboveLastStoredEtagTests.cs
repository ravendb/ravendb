using System;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Operations.OngoingTasks;
using Raven.Server.Config;
using Raven.Server.Documents;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Server.Replication
{
    public class SenderEtagAboveLastStoredEtagTests : ReplicationTestBase
    {
        public SenderEtagAboveLastStoredEtagTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.BackupExportImport | RavenTestCategory.Replication)]
        public async Task SenderWaitsForChanges_WhenDestinationHasAnEtagAboveTheSourcesLastStoredEtag()
        {
            var backupPath = NewDataPath(suffix: "BackupFolder");

            // The test server sends a heartbeat every second; with 15 seconds the sender has no reason to scan again within the 3 seconds below.
            using (var original = GetDocumentStore(new Options
            {
                RunInMemory = false,
                ModifyDatabaseRecord = record => record.Settings[RavenConfiguration.GetKey(x => x.Replication.ReplicationMinimalHeartbeat)] = "15"
            }))
            {
                for (int i = 1; i <= 5; i++)
                {
                    using (var session = original.OpenAsyncSession())
                    {
                        await session.StoreAsync(new User { Name = "users/" + i }, "users/" + i);
                        await session.SaveChangesAsync();
                    }
                }

                var config = Backup.CreateBackupConfiguration(backupPath, BackupType.Snapshot);
                await Backup.UpdateConfigAndRunBackupAsync(Server, config, original);
            }

            using (var source = GetDocumentStore(new Options { CreateDatabase = false }))
            using (Backup.RestoreDatabase(source, new RestoreBackupConfiguration
            {
                BackupLocation = Directory.GetDirectories(backupPath).First(),
                DatabaseName = source.Database
            }))
            using (var destination = GetDocumentStore())
            {
                var sourceDb = await GetDatabase(source.Database);
                var destinationDb = await GetDatabase(destination.Database);
                Assert.Equal(TimeSpan.FromSeconds(15), sourceDb.Configuration.Replication.ReplicationMinimalHeartbeat.AsTimeSpan);

                // The restore takes an etag for the new change vector outside the transaction merger, so the
                // source's change vector holds an etag of its own above the last etag it has stored.
                long lastStoredEtag;
                using (sourceDb.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext ctx))
                using (ctx.OpenReadTransaction())
                {
                    lastStoredEtag = sourceDb.DocumentsStorage.ReadLastEtag(ctx.Transaction.InnerTransaction);
                    var ownEtag = ChangeVectorUtils.GetEtagById(DocumentsStorage.GetDatabaseChangeVector(ctx), sourceDb.DbBase64Id);
                    Assert.True(ownEtag > lastStoredEtag, $"own etag in change vector {ownEtag}, last stored etag {lastStoredEtag}");
                }

                var replication = await SetupReplicationAsync(source, destination);
                Assert.True(WaitForDocument(destination, "users/5"));

                // The source's heartbeat carries its change vector, so the destination takes that etag.
                var destinationHasTheEtag = await WaitForValueAsync(() =>
                {
                    using (destinationDb.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext ctx))
                    using (ctx.OpenReadTransaction())
                        return ChangeVectorUtils.GetEtagById(DocumentsStorage.GetDatabaseChangeVector(ctx), sourceDb.DbBase64Id) > lastStoredEtag;
                }, true, timeout: 30_000);
                Assert.True(destinationHasTheEtag);

                await source.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(replication[0].TaskId, OngoingTaskType.Replication, disable: true));
                Assert.False(await WaitForValueAsync(() => sourceDb.ReplicationLoader.OutgoingHandlers.Any(), false));

                long calls = 0;
                var firstCall = new TaskCompletionSource<object>(TaskCreationOptions.RunContinuationsAsynchronously);
                sourceDb.ReplicationLoader.ForTestingPurposesOnly().OnOutgoingReplicationStart = handler =>
                {
                    handler.ForTestingPurposesOnly().BeforeExecuteReplicationOnce = _ =>
                    {
                        Interlocked.Increment(ref calls);
                        firstCall.TrySetResult(null);
                    };
                };

                // A new connection: the handshake gives the sender the destination's change vector.
                await source.Maintenance.SendAsync(new ToggleOngoingTaskStateOperation(replication[0].TaskId, OngoingTaskType.Replication, disable: false));
                Assert.Same(firstCall.Task, await Task.WhenAny(firstCall.Task, Task.Delay(TimeSpan.FromSeconds(30))));

                // No write on the source: the sender scans, sends a heartbeat that moves the destination to that etag,
                // scans once more and finds nothing new, then waits for changes. It must not scan again and again.
                await Task.Delay(TimeSpan.FromSeconds(3));
                var callsIn3Seconds = Interlocked.Read(ref calls);
                Assert.True(callsIn3Seconds <= 2, $"the sender scanned {callsIn3Seconds} times in 3 seconds with nothing to send");
            }
        }

        private class User
        {
            public string Name { get; set; }
        }
    }
}

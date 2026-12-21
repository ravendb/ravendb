using System;
using System.Collections.Generic;
using System.Linq;
using System.Net.Http;
using System.Text;
using System.Threading.Tasks;
using FastTests;
using Newtonsoft.Json;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.Backups;
using Raven.Server;
using Raven.Server.Config;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.Documents.TransactionMerger.Commands;
using Sparrow.Json;
using Sparrow.Server.Json.Sync;
using Xunit;

namespace SlowTests.Server.Documents.PeriodicBackup;

internal static class BackupHistoryTestHelper
{
    internal static TestBase.ServerCreationOptions ServerOptionsThatUnloadIdleDatabases(int maxIdleTimeInSec) =>
        new()
        {
            RunInMemory = false,
            CustomSettings = new Dictionary<string, string>
            {
                [RavenConfiguration.GetKey(x => x.Databases.MaxIdleTime)] = maxIdleTimeInSec.ToString(),
                [RavenConfiguration.GetKey(x => x.Databases.FrequencyToCheckForIdle)] = "3",
                [RavenConfiguration.GetKey(x => x.Backup.BackupRunnerFrequency)] = "1"
            }
        };

    internal static Task<HttpResponseMessage> PostToEndpointAsync(DocumentStore store, string path, string[] databases, string query, string[] overlapDatabases = null) =>
        store.GetRequestExecutor().HttpClient.PostAsync($"{store.Urls.First()}/{path}?{query}",
            new StringContent(JsonConvert.SerializeObject(new { Databases = databases, OverlapDatabases = overlapDatabases }), Encoding.UTF8, "application/json"));

    internal static async Task<BlittableJsonReaderObject> PostAndReadResultAsync(JsonOperationContext context, DocumentStore store, string path, string[] databases, string query,
        string resultName, string[] overlapDatabases = null)
    {
        using var response = await PostToEndpointAsync(store, path, databases, query, overlapDatabases);
        var body = await response.Content.ReadAsStringAsync();
        Assert.True(response.IsSuccessStatusCode, $"POST {path}?{query} for [{string.Join(", ", databases)}] returned {(int)response.StatusCode}: {body}");

        return GetObject(context.Sync.ReadForMemory(body, path), resultName);
    }

    internal static BlittableJsonReaderObject GetObject(BlittableJsonReaderObject json, string name)
    {
        Assert.True(json.TryGet(name, out BlittableJsonReaderObject value) && value != null, $"Missing `{name}` in {json}");
        return value;
    }

    internal static Task StoreHistoryEntryAsync(RavenServer server, string databaseName, long taskId, DateTime createdAt, DateTime? lastFullBackup, bool isFull = true, string error = null,
        string taskName = "RavenDB-19358", long durationInMs = 0, bool skipped = false, BackupTrigger trigger = BackupTrigger.Scheduled)
    {
        var entry = CreateHistoryEntry(server, taskId, createdAt, lastFullBackup, isFull, error, taskName, durationInMs, skipped, trigger);
        return server.ServerStore.Engine.TxMerger.Enqueue(new UpdateBackupHistoryCommand([new BackupHistoryUpdate(databaseName, taskId, entry, new BackupResult())]));
    }

    internal static BackupHistoryEntry CreateHistoryEntry(RavenServer server, long taskId, DateTime createdAt, DateTime? lastFullBackup, bool isFull, string error, string taskName,
        long durationInMs, bool skipped, BackupTrigger trigger)
    {
        var status = new PeriodicBackupStatus
        {
            TaskId = taskId,
            IsFull = isFull,
            BackupType = BackupType.Backup,
            NodeTag = server.ServerStore.NodeTag,
            DurationInMs = durationInMs,
            LastFullBackup = lastFullBackup,
            LastFullBackupInternal = isFull ? createdAt : lastFullBackup,
            LastIncrementalBackupInternal = isFull ? null : createdAt,
            Error = error == null ? null : new Error { Exception = error, At = createdAt }
        };

        return new BackupHistoryEntry(status, taskName, trigger, skipped);
    }
}

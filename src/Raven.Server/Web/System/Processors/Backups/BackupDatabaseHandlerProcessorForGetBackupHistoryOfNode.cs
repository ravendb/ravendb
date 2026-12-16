using System.Collections.Generic;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Sparrow.Json.Parsing;

namespace Raven.Server.Web.System.Processors.Backups;

internal sealed class BackupDatabaseHandlerProcessorForGetBackupHistoryOfNode : AbstractBackupHistoryListHandlerProcessor
{
    public BackupDatabaseHandlerProcessorForGetBackupHistoryOfNode([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected override DynamicJsonValue CreateRequestBodyForNode() => new BackupHistoryRequest { Databases = RequestedDatabaseNames }.ToJson();

    protected override Task JoinOtherNodesAsync(BackupHistory backupHistory, BackupHistoryQuery query, List<string> nonExistingDatabases) => Task.CompletedTask;
}

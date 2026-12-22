using System;
using System.Collections.Generic;
using System.Linq;
using JetBrains.Annotations;
using Raven.Client.Exceptions;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Documents.PeriodicBackup.BackupHistory;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using static Raven.Server.Web.System.Processors.Backups.BackupActivityRequestHelper;

namespace Raven.Server.Web.System.Processors.Backups;

internal abstract class AbstractBackupHistoryHandlerProcessor : AbstractBackupActivityHandlerProcessor
{
    protected AbstractBackupHistoryHandlerProcessor([NotNull] RequestHandler requestHandler) : base(requestHandler)
    {
    }

    protected static IEnumerable<string> GetDatabaseNamesWithHistory(TransactionOperationContext context) =>
        BackupHistoryStorage.GetDatabaseNames(context).Select(ShardHelper.ToDatabaseName).Distinct(StringComparer.OrdinalIgnoreCase);

    protected BackupHistoryQuery GetQuery(int? shardNumber)
    {
        var requestedTaskId = RequestHandler.GetLongQueryString("taskId", required: false);
        var fullBackupCreatedAt = GetUtcDateTimeQueryString(RequestHandler, "fullBackupCreatedAt", required: false);

        if (fullBackupCreatedAt.HasValue && requestedTaskId.HasValue == false)
            throw new BadRequestException("'taskId' must be specified when 'fullBackupCreatedAt' is specified");

        return new BackupHistoryQuery
        {
            ShardNumber = shardNumber,
            TaskId = requestedTaskId,
            FullBackupTicks = fullBackupCreatedAt?.Ticks,
            From = GetUtcDateTimeQueryString(RequestHandler, FromParameter, required: false),
            To = GetUtcDateTimeQueryString(RequestHandler, ToParameter, required: false),
            TaskName = RequestHandler.GetStringQueryString(TaskNameParameter, required: false),
            Triggers = GetEnumValuesQueryString<BackupTrigger>(RequestHandler, "trigger"),
            RunTypes = GetEnumValuesQueryString<BackupRunType>(RequestHandler, RunTypeParameter),
            NodeTags = GetNodeTagsQueryString(RequestHandler),
            Statuses = GetEnumValuesQueryString<BackupRunStatus>(RequestHandler, StatusParameter),
            Start = RequestHandler.GetStart(),
            PageSize = RequestHandler.GetPageSize(),
            SortBy = RequestHandler.GetEnumQueryString<BackupActivitySortBy>(SortByParameter, required: false),
            Descending = RequestHandler.GetBoolValueQueryString(DescendingParameter, required: false) ?? true,
            GroupBy = RequestHandler.GetEnumQueryString<BackupHistoryGroupBy>("groupBy", required: false),
            CountTotal = RequestHandler.GetBoolValueQueryString("countTotal", required: false) ?? true
        };
    }
}

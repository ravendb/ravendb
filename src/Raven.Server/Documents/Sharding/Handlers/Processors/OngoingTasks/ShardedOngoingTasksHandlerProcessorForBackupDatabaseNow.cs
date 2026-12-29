using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Microsoft.AspNetCore.Http;
using Raven.Client;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Exceptions;
using Raven.Client.Exceptions.Database;
using Raven.Client.Http;
using Raven.Client.Util;
using Raven.Server.Documents.Handlers.Processors.OngoingTasks;
using Raven.Server.Documents.Sharding.Executors;
using Raven.Server.Documents.Sharding.Operations;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;

namespace Raven.Server.Documents.Sharding.Handlers.Processors.OngoingTasks
{
    internal sealed class ShardedOngoingTasksHandlerProcessorForBackupDatabaseNow : AbstractOngoingTasksHandlerProcessorForBackupDatabaseNow<ShardedDatabaseRequestHandler, TransactionOperationContext>
    {
        public ShardedOngoingTasksHandlerProcessorForBackupDatabaseNow([NotNull] ShardedDatabaseRequestHandler requestHandler) : base(requestHandler)
        {
        }

        protected override async ValueTask<(long OperationId, bool IsResponsibleNode)> ScheduleBackupOperationAsync(long taskId, bool isFullBackup, long operationId,  DateTime? __, bool ignoreConcurrencyLimit)
        {
            // backup might be already running on one of the shards, get the current operation id from that shard if so
            var (shardsOperationId, nodeTagPerShard) =
                await RequestHandler.ShardExecutor.ExecuteParallelForAllAsync(new ShardedGetOperationIdForBackupOperation(RequestHandler.HttpContext, taskId));
            
            if (shardsOperationId != Constants.Operations.InvalidOperationId)
                throw new BackupAlreadyRunningException($"Can't start backup with taskId {taskId} because it is already running under operation id {shardsOperationId}")
                {
                    OperationId = shardsOperationId,
                    NodeTag = ServerStore.NodeTag
                };
            
            await HoldPlaceOnAllShardsAsync(nodeTagPerShard, taskId, operationId, ignoreConcurrencyLimit);

            // backup isn't running on any shard, use the operation id we got to create a new backup task
            var token = RequestHandler.CreateTimeLimitedBackgroundOperationToken();
            var startTime = SystemTime.UtcNow;
            var t = RequestHandler.DatabaseContext.Operations.AddRemoteOperation<OperationIdResult<StartBackupOperationResult>, ShardedBackupResult, ShardedBackupProgress>(operationId,
                Server.Documents.Operations.OperationType.DatabaseBackup,
                "Backup of sharded database : " + RequestHandler.DatabaseName,
                detailedDescription: null,
                (_, shardNumber) => new StartBackupOperation.StartBackupCommand(isFullBackup, taskId, operationId, startTime, ignoreConcurrencyLimit),
                token: token);
            
            _ = t.ContinueWith(_ =>
            {
                token.Dispose();
            });

            return (operationId, IsResponsibleNode: true);
        }

        private async Task HoldPlaceOnAllShardsAsync(Dictionary<int, string> nodeTagPerShard, long taskId, long operationId, bool ignoreConcurrencyLimit)
        {
            var timeout = ServerStore.Configuration.Cluster.OperationTimeout.AsTimeSpan;
            var shards = nodeTagPerShard.Keys.ToArray();

            try
            {
                using (var holdPlaceToken = RequestHandler.CreateHttpRequestBoundTimeLimitedOperationToken(timeout))
                {
                    var limitReachedMessage = await RequestHandler.ShardExecutor.ExecuteParallelForShardsAsync(shards,
                        new ShardedHoldBackupPlaceOperation(RequestHandler.HttpContext, nodeTagPerShard, taskId, operationId, ignoreConcurrencyLimit), holdPlaceToken.Token);

                    if (limitReachedMessage.Length > 0)
                        throw new ConcurrentBackupsLimitReachedException(limitReachedMessage);
                }
            }
            catch (Exception e)
            {
                using (var giveBackToken = new OperationCancelToken(timeout, RequestHandler.DatabaseContext.DatabaseShutdown))
                {
                    await RequestHandler.ShardExecutor.ExecuteParallelAndIgnoreErrorsForShardsAsync(shards,
                        new ShardedGiveBackBackupPlaceOperation(RequestHandler.HttpContext, nodeTagPerShard, taskId, operationId), giveBackToken.Token);
                }

                if (e is OperationCanceledException &&
                    RequestHandler.DatabaseContext.DatabaseShutdown.IsCancellationRequested == false &&
                    RequestHandler.AbortRequestToken.IsCancellationRequested == false)
                {
                    throw new RavenTimeoutException($"Can't start backup with taskId {taskId} of sharded database '{RequestHandler.DatabaseName}' because not all shards answered within {timeout}", e)
                    {
                        FailImmediately = true
                    };
                }

                throw;
            }
        }

        protected override long GetNextOperationId()
        {
            return RequestHandler.DatabaseContext.Operations.GetNextOperationId();
        }

        private readonly struct ShardedHoldBackupPlaceOperation : IShardedOperation<HoldBackupPlaceResult, string>
        {
            private readonly HttpContext _httpContext;
            private readonly Dictionary<int, string> _nodeTagPerShard;
            private readonly long _taskId;
            private readonly long _operationId;
            private readonly bool _ignoreConcurrencyLimit;

            public ShardedHoldBackupPlaceOperation(HttpContext httpContext, Dictionary<int, string> nodeTagPerShard, long taskId, long operationId, bool ignoreConcurrencyLimit)
            {
                _httpContext = httpContext;
                _nodeTagPerShard = nodeTagPerShard;
                _taskId = taskId;
                _operationId = operationId;
                _ignoreConcurrencyLimit = ignoreConcurrencyLimit;
            }

            public HttpRequest HttpRequest => _httpContext.Request;

            public string Combine(Dictionary<int, ShardExecutionResult<HoldBackupPlaceResult>> results)
            {
                return string.Join(". ", results.Values.Select(x => x.Result.LimitReachedMessage).Where(x => x != null).Distinct());
            }

            public RavenCommand<HoldBackupPlaceResult> CreateCommandForShard(int shardNumber) =>
                new HoldBackupPlaceCommand(_taskId, _operationId, _ignoreConcurrencyLimit) { SelectedNodeTag = _nodeTagPerShard[shardNumber] };
        }

        private readonly struct ShardedGiveBackBackupPlaceOperation : IShardedOperation
        {
            private readonly HttpContext _httpContext;
            private readonly Dictionary<int, string> _nodeTagPerShard;
            private readonly long _taskId;
            private readonly long _operationId;

            public ShardedGiveBackBackupPlaceOperation(HttpContext httpContext, Dictionary<int, string> nodeTagPerShard, long taskId, long operationId)
            {
                _httpContext = httpContext;
                _nodeTagPerShard = nodeTagPerShard;
                _taskId = taskId;
                _operationId = operationId;
            }

            public HttpRequest HttpRequest => _httpContext.Request;

            public RavenCommand<object> CreateCommandForShard(int shardNumber) =>
                new GiveBackBackupPlaceCommand(_taskId, _operationId) { SelectedNodeTag = _nodeTagPerShard[shardNumber] };
        }

        internal readonly struct ShardedGetOperationIdForBackupOperation : IShardedOperation<OperationIdResult, (long OperationId, Dictionary<int, string> NodeTagPerShard)>
        {
            private readonly long _taskId;
            private readonly HttpContext _httpContext;

            public ShardedGetOperationIdForBackupOperation(HttpContext httpContext, long taskId)
            {
                _taskId = taskId;
                _httpContext = httpContext;
            }

            public HttpRequest HttpRequest => _httpContext.Request;

            public (long OperationId, Dictionary<int, string> NodeTagPerShard) Combine(Dictionary<int, ShardExecutionResult<OperationIdResult>> results)
            {
                var nodeTagPerShard = new Dictionary<int, string>();

                foreach (var (shardNumber, shardResult) in results)
                {
                    var operationIdResult = shardResult.Result;
                    if (operationIdResult != null)
                    {
                        // if one of the backups is still running it will return its current operationId
                        if (operationIdResult.OperationId != Constants.Operations.InvalidOperationId)
                            return (operationIdResult.OperationId, nodeTagPerShard);

                        nodeTagPerShard[shardNumber] = operationIdResult.OperationNodeTag;
                    }
                }
                
                return (Constants.Operations.InvalidOperationId, nodeTagPerShard);
            }

            public RavenCommand<OperationIdResult> CreateCommandForShard(int shardNumber) => 
                new GetRunningBackupStatusCommand(_taskId);
        }
    }
}

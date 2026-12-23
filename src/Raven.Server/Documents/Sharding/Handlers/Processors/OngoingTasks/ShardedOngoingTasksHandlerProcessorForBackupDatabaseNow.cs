using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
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
using Raven.Server.ServerWide.Commands.PeriodicBackup;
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
            var token = RequestHandler.CreateTimeLimitedBackgroundOperationToken();
            
            var timeout = ServerStore.Configuration.Cluster.OperationTimeout.AsTimeSpan;

            try
            {
                using (var askToken = RequestHandler.CreateHttpRequestBoundTimeLimitedOperationToken(timeout))
                {
                    // backup might be already running on one of the shards, get the current operation id from that shard if so
                    var shardsOperationId =
                        await RequestHandler.ShardExecutor.ExecuteParallelForAllAsync(new ShardedGetOperationIdForBackupOperation(RequestHandler.HttpContext, taskId), askToken.Token);

                    if (shardsOperationId != Constants.Operations.InvalidOperationId)
                        throw new BackupAlreadyRunningException($"Can't start backup with taskId {taskId} because it is already running under operation id {shardsOperationId}")
                        {
                            OperationId = shardsOperationId,
                            NodeTag = ServerStore.NodeTag
                        };

                    if (ServerStore.Engine.CommandsVersionManager.CanPutCommand(nameof(UpdatePeriodicBackupStatusBatchCommand)))
                        await HoldPlaceOnAllShardsAsync(taskId, operationId, ignoreConcurrencyLimit, timeout, askToken.Token);
                }
            }
            catch (OperationCanceledException e) when (RequestHandler.DatabaseContext.DatabaseShutdown.IsCancellationRequested == false)
            {
                throw new RavenTimeoutException($"Can't start backup with taskId {taskId} of sharded database '{RequestHandler.DatabaseName}' because not all shards answered within {timeout}", e)
                {
                    FailImmediately = true
                };
            }

            // backup isn't running on any shard, use the operation id we got to create a new backup task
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

        private async Task HoldPlaceOnAllShardsAsync(long taskId, long operationId, bool ignoreConcurrencyLimit, TimeSpan timeout, CancellationToken token)
        {
            try
            {
                var fullNodes = await RequestHandler.ShardExecutor.ExecuteParallelForAllAsync(
                    new ShardedHoldBackupPlaceOperation(RequestHandler.HttpContext, taskId, operationId, ignoreConcurrencyLimit), token);

                if (fullNodes.Count > 0)
                    throw new ConcurrentBackupsLimitReachedException($"Failed to start backup with taskId {taskId} of sharded database '{RequestHandler.DatabaseName}' " +
                                                                     $"on node '{string.Join("' and on node '", fullNodes)}'. The maximum number of concurrent backup tasks is reached.");
            }
            catch
            {
                using (var giveBackToken = new OperationCancelToken(timeout, RequestHandler.DatabaseContext.DatabaseShutdown))
                {
                    await RequestHandler.ShardExecutor.ExecuteParallelAndIgnoreErrorsForShardsAsync(RequestHandler.DatabaseContext.ShardsTopology.Keys.ToArray(),
                        new ShardedGiveBackBackupPlaceOperation(RequestHandler.HttpContext, taskId, operationId), giveBackToken.Token);
                }

                throw;
            }
        }

        protected override long GetNextOperationId()
        {
            return RequestHandler.DatabaseContext.Operations.GetNextOperationId();
        }

        private readonly struct ShardedHoldBackupPlaceOperation : IShardedOperation<HoldBackupPlaceResult, SortedSet<string>>
        {
            private readonly HttpContext _httpContext;
            private readonly long _taskId;
            private readonly long _operationId;
            private readonly bool _ignoreConcurrencyLimit;

            public ShardedHoldBackupPlaceOperation(HttpContext httpContext, long taskId, long operationId, bool ignoreConcurrencyLimit)
            {
                _httpContext = httpContext;
                _taskId = taskId;
                _operationId = operationId;
                _ignoreConcurrencyLimit = ignoreConcurrencyLimit;
            }

            public HttpRequest HttpRequest => _httpContext.Request;

            public SortedSet<string> Combine(Dictionary<int, ShardExecutionResult<HoldBackupPlaceResult>> results)
            {
                var fullNodes = new SortedSet<string>();

                foreach (var shardResult in results.Values)
                {
                    if (shardResult.Result.LimitReached)
                        fullNodes.Add(shardResult.Result.NodeTag);
                }

                return fullNodes;
            }

            public RavenCommand<HoldBackupPlaceResult> CreateCommandForShard(int shardNumber) => new HoldBackupPlaceCommand(_taskId, _operationId, _ignoreConcurrencyLimit);
        }

        private readonly struct ShardedGiveBackBackupPlaceOperation : IShardedOperation
        {
            private readonly HttpContext _httpContext;
            private readonly long _taskId;
            private readonly long _operationId;

            public ShardedGiveBackBackupPlaceOperation(HttpContext httpContext, long taskId, long operationId)
            {
                _httpContext = httpContext;
                _taskId = taskId;
                _operationId = operationId;
            }

            public HttpRequest HttpRequest => _httpContext.Request;

            public RavenCommand<object> CreateCommandForShard(int shardNumber) => new GiveBackBackupPlaceCommand(_taskId, _operationId);
        }

        internal readonly struct ShardedGetOperationIdForBackupOperation : IShardedOperation<OperationIdResult, long>
        {
            private readonly long _taskId;
            private readonly HttpContext _httpContext;

            public ShardedGetOperationIdForBackupOperation(HttpContext httpContext, long taskId)
            {
                _taskId = taskId;
                _httpContext = httpContext;
            }

            public HttpRequest HttpRequest => _httpContext.Request;

            public long Combine(Dictionary<int, ShardExecutionResult<OperationIdResult>> results)
            {
                foreach (var (shardNumber, shardResult) in results)
                {
                    var operationIdResult = shardResult.Result;
                    if (operationIdResult != null)
                    {
                        // if one of the backups is still running it will return its current operationId
                        if (operationIdResult.OperationId != Constants.Operations.InvalidOperationId)
                            return operationIdResult.OperationId;
                    }
                }
                
                return Constants.Operations.InvalidOperationId;
            }

            public RavenCommand<OperationIdResult> CreateCommandForShard(int shardNumber) => 
                new GetRunningBackupStatusCommand(_taskId);
        }
    }
}

using System;
using System.Net.Http;
using Raven.Client.Documents.Conventions;
using Raven.Client.Http;
using Raven.Client.Json.Serialization;
using Sparrow.Extensions;
using Sparrow.Json;

namespace Raven.Client.Documents.Operations.Backups
{
    /// <summary>
    /// Operation to start a backup task in the database.
    /// </summary>
    public sealed class StartBackupOperation : IMaintenanceOperation<OperationIdResult<StartBackupOperationResult>>
    {
        private readonly bool _isFullBackup;
        private readonly long _taskId;
        private readonly bool _ignoreConcurrencyLimit;

        /// <inheritdoc cref="StartBackupOperation"/>
        /// <param name="isFullBackup">Determines whether the backup is a full backup (<c>true</c>) or an incremental backup (<c>false</c>).</param>
        /// <param name="taskId">The identifier of the backup task to start.</param>
        public StartBackupOperation(bool isFullBackup, long taskId)
            : this(isFullBackup, taskId, ignoreConcurrencyLimit: false)
        {
        }

        public StartBackupOperation(bool isFullBackup, long taskId, bool ignoreConcurrencyLimit)
        {
            _isFullBackup = isFullBackup;
            _taskId = taskId;
            _ignoreConcurrencyLimit = ignoreConcurrencyLimit;
        }

        public RavenCommand<OperationIdResult<StartBackupOperationResult>> GetCommand(DocumentConventions conventions, JsonOperationContext context)
        {
            return new StartBackupCommand(_isFullBackup, _taskId, _ignoreConcurrencyLimit);
        }

        internal sealed class StartBackupCommand : RavenCommand<OperationIdResult<StartBackupOperationResult>>
        {
            public override bool IsReadRequest => true;

            private readonly bool? _isFullBackup;
            private readonly long _taskId;
            private readonly bool _ignoreConcurrencyLimit;
            private readonly long? _operationId;
            private readonly DateTime? _startTime;

            public StartBackupCommand(bool? isFullBackup, long taskId, bool ignoreConcurrencyLimit)
            {
                _isFullBackup = isFullBackup;
                _taskId = taskId;
                _ignoreConcurrencyLimit = ignoreConcurrencyLimit;
            }

            internal StartBackupCommand(bool? isFullBackup, long taskId, long operationId, DateTime? startTime, bool ignoreConcurrencyLimit) : this(isFullBackup, taskId, ignoreConcurrencyLimit)
            {
                _operationId = operationId;
                _startTime = startTime;
            }

            public override HttpRequestMessage CreateRequest(JsonOperationContext ctx, ServerNode node, out string url)
            {
                url = $"{node.Url}/databases/{node.Database}/admin/backup/database?taskId={_taskId}";

                if (_isFullBackup.HasValue)
                    url += $"&isFullBackup={_isFullBackup}";
                if (_operationId.HasValue)
                    url += $"&operationId={_operationId}";
                if (_startTime.HasValue)
                    url += $"&startTime={_startTime.Value.GetDefaultRavenFormat()}";
                if (_ignoreConcurrencyLimit)
                    url += "&ignoreConcurrencyLimit=true";

                var request = new HttpRequestMessage
                {
                    Method = HttpMethod.Post
                };

                return request;
            }

            public override void SetResponse(JsonOperationContext context, BlittableJsonReaderObject response, bool fromCache)
            {
                if (response == null)
                    ThrowInvalidResponse();

                var result = JsonDeserializationClient.BackupDatabaseNowResult(response);
                var operationIdResult = JsonDeserializationClient.OperationIdResult(response);
                // OperationNodeTag used to fetch operation status
                operationIdResult.OperationNodeTag ??= result.ResponsibleNode;
                Result = operationIdResult.ForResult(result);
            }
        }
    }

    public sealed class StartBackupOperationResult
    {
        public string ResponsibleNode { get; set; }

        public long OperationId { get; set; }
    }
}

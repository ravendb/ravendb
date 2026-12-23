using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using Raven.Client;
using Raven.Client.Documents.Commands.Batches;
using Raven.Client.Exceptions;
using Raven.Client.ServerWide;
using Raven.Client.Util;
using Raven.Server.Documents;
using Raven.Server.Documents.Handlers.Batches;
using Raven.Server.Documents.PeriodicBackup;
using Raven.Server.Json;
using Raven.Server.Rachis;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow.Binary;
using Sparrow.Extensions;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Server;
using Voron;
using Voron.Data.BTrees;
using Voron.Data.Tables;
using static Raven.Client.Exceptions.ClusterTransactionConcurrencyException;

namespace Raven.Server.ServerWide.Commands
{
    public sealed class ClusterTransactionCommand : CommandBase
    {
        public string DatabaseName;

        public string DatabaseRecordId;
        public string ClusterTransactionId;

        public long DatabaseCommandsCount;
        //We take the current ticks in advance to ensure consistent results of the command execution on all nodes
        public long CommandCreationTicks = long.MinValue;

        public sealed class ClusterTransactionDataCommand : IDynamicJson, IDisposable
        {
            public CommandType Type;
            public string Id;
            public BlittableJsonReaderObject Document;
            public string ChangeVector;
            public long Index;
            public BackupKind? FromBackup;
            public string Error;

            public static ClusterTransactionDataCommand FromCommandData(BatchRequestParser.CommandData command)
            {
                if (command.IdPrefixed)
                {
                    throw new RachisApplyException("Deleting by prefix is not supported on cluster transaction");
                }

                return new ClusterTransactionDataCommand
                {
                    Id = command.Id,
                    ChangeVector = command.OriginalChangeVector ?? command.ChangeVector,
                    Document = command.Document,
                    Index = command.Index,
                    Type = command.Type,
                    FromBackup = null
                };
            }

            public DynamicJsonValue ToJson(JsonOperationContext context)
            {
                var djv = ToJsonInternal();
                djv[nameof(Document)] = Document?.Clone(context);
                return djv;
            }

            public DynamicJsonValue ToJson()
            {
                var djv = ToJsonInternal();
                djv[nameof(Document)] = Document;
                return djv;
            }
            
            private DynamicJsonValue ToJsonInternal()
            {
                var djv = new DynamicJsonValue
                {
                    [nameof(Type)] = Type,
                    [nameof(Id)] = Id,
                    [nameof(Index)] = Index,
                    [nameof(ChangeVector)] = ChangeVector,
                    [nameof(Error)] = Error
                };

                if (FromBackup.HasValue)
                    djv[nameof(FromBackup)] = FromBackup.Value;

                return djv;
            }

            public void Dispose()
            {
                Document?.Dispose();
        }
        }

        public sealed class ClusterTransactionErrorInfo : IDynamicJson
        {
            public string Message;
            public ConcurrencyViolation Violation;

            public DynamicJsonValue ToJson()
            {
                return new DynamicJsonValue
                {
                    [nameof(Message)] = Message,
                    [nameof(Violation)] = Violation.ToJson()
                };
            }
        }

        public sealed class ClusterTransactionOptions : IDynamicJson
        {
            public string TaskId;
            public TimeSpan? WaitForIndexesTimeout;
            public bool WaitForIndexThrow;
            public string[] SpecifiedIndexesQueryString;
            public bool? DisableAtomicDocumentWrites;

            public ClusterTransactionOptions() { }

            public ClusterTransactionOptions(string taskId, bool disableAtomicDocumentWrites, int clusterMinVersion)
            {
                TaskId = taskId;
                DisableAtomicDocumentWrites = disableAtomicDocumentWrites || clusterMinVersion < 52_000; // for mixed cluster, retain the old behaviour
            }

            public DynamicJsonValue ToJson()
            {
                return new DynamicJsonValue
                {
                    [nameof(TaskId)] = TaskId,
                    [nameof(WaitForIndexesTimeout)] = WaitForIndexesTimeout,
                    [nameof(WaitForIndexThrow)] = WaitForIndexThrow,
                    [nameof(SpecifiedIndexesQueryString)] = SpecifiedIndexesQueryString != null ? new DynamicJsonArray(SpecifiedIndexesQueryString) : null,
                    [nameof(DisableAtomicDocumentWrites)] = DisableAtomicDocumentWrites
                };
            }
        }

        public List<ClusterTransactionDataCommand> ClusterCommands = new List<ClusterTransactionDataCommand>();
        public BlittableJsonReaderObject SerializedDatabaseCommands;

        [JsonDeserializationIgnore]
        public ClusterTransactionOptions Options;

        [JsonDeserializationIgnore]
        public readonly List<ClusterTransactionDataCommand> DatabaseCommands = new List<ClusterTransactionDataCommand>();

        public bool FromBackup;

        public ClusterTransactionCommand() { }

        public ClusterTransactionCommand(
            string databaseName,
            char identityPartsSeparator,
            DatabaseTopology topology,
            ArraySegment<BatchRequestParser.CommandData> commandParsedCommands,
            ClusterTransactionOptions options, string uniqueRequestId) : this(databaseName, topology, options, uniqueRequestId)
        {
            foreach (var commandData in commandParsedCommands)
            {
                var command = ClusterTransactionDataCommand.FromCommandData(commandData);
                ClusterCommandValidation(command, identityPartsSeparator);
                switch (command.Type)
                {
                    case CommandType.PUT:
                    case CommandType.DELETE:
                        DatabaseCommands.Add(command);
                        break;
                    case CommandType.CompareExchangePUT:
                    case CommandType.CompareExchangeDELETE:
                        ClusterCommands.Add(command);
                        break;
                    default:
                        throw new RachisApplyException($"The type '{commandData.Type}' is not supported in '{nameof(ClusterTransactionCommand)}.'");
                }
            }

            DatabaseCommandsCount = DatabaseCommands.Count;
        }

        public ClusterTransactionCommand(
            string databaseName,
            char identityPartsSeparator,
            DatabaseTopology topology,
            ArraySegment<ClusterTransactionDataCommand> commandParsedCommands,
            ClusterTransactionOptions options,
            string uniqueRequestId) : this(databaseName, topology, options, uniqueRequestId)
        {
            foreach (var command in commandParsedCommands)
            {
                ClusterCommandValidation(command, identityPartsSeparator);
                switch (command.Type)
                {
                    case CommandType.PUT:
                    case CommandType.DELETE:
                        DatabaseCommands.Add(command);
                        break;
                    case CommandType.CompareExchangePUT:
                    case CommandType.CompareExchangeDELETE:
                        ClusterCommands.Add(command);
                        break;
                    default:
                        throw new RachisApplyException($"The type '{command.Type}' is not supported in '{nameof(ClusterTransactionCommand)}.'");
                }
            }

            DatabaseCommandsCount = DatabaseCommands.Count;
        }

        public ClusterTransactionCommand(
            string databaseName,
            char identityPartsSeparator,
            string clusterTransactionId,
            ArraySegment<BatchRequestParser.CommandData> commandParsedCommands,
            ClusterTransactionOptions options,
            string uniqueRequestId) : base(uniqueRequestId)
        {
            AssertDatabaseName(databaseName);

            DatabaseName = databaseName;
            ClusterTransactionId = clusterTransactionId;
            Options = options;
            CommandCreationTicks = SystemTime.UtcNow.Ticks;

            foreach (var commandData in commandParsedCommands)
            {
                var command = ClusterTransactionDataCommand.FromCommandData(commandData);
                ClusterCommandValidation(command, identityPartsSeparator);
                switch (commandData.Type)
                {
                    case CommandType.PUT:
                    case CommandType.DELETE:
                        DatabaseCommands.Add(command);
                        break;
                    case CommandType.CompareExchangePUT:
                    case CommandType.CompareExchangeDELETE:
                        ClusterCommands.Add(command);
                        break;
                    default:
                        throw new RachisApplyException($"The type '{commandData.Type}' is not supported in '{nameof(ClusterTransactionCommand)}.'");
                }
            }

            DatabaseCommandsCount = DatabaseCommands.Count;
        }

        public ClusterTransactionCommand(
            string databaseName,
            char identityPartsSeparator,
            ArraySegment<ClusterTransactionDataCommand> commandParsedCommands,
            ClusterTransactionOptions options,
            string uniqueRequestId) : base(uniqueRequestId)
        {
            AssertDatabaseName(databaseName);

            DatabaseName = databaseName;
            Options = options;
            CommandCreationTicks = SystemTime.UtcNow.Ticks;

            foreach (var command in commandParsedCommands)
            {
                ClusterCommandValidation(command, identityPartsSeparator);
                switch (command.Type)
                {
                    case CommandType.PUT:
                    case CommandType.DELETE:
                        DatabaseCommands.Add(command);
                        break;
                    case CommandType.CompareExchangePUT:
                    case CommandType.CompareExchangeDELETE:
                        ClusterCommands.Add(command);
                        break;
                    default:
                        throw new RachisApplyException($"The type '{command.Type}' is not supported in '{nameof(ClusterTransactionCommand)}.'");
                }
            }

            DatabaseCommandsCount = DatabaseCommands.Count;
        }

        private ClusterTransactionCommand(
            string databaseName,
            DatabaseTopology topology,
            ClusterTransactionOptions options,
            string uniqueRequestId) : base(uniqueRequestId)
        {
            AssertDatabaseName(databaseName);

            DatabaseName = databaseName;
            DatabaseRecordId = topology.DatabaseTopologyIdBase64 ?? Guid.NewGuid().ToBase64Unpadded();
            ClusterTransactionId = topology.ClusterTransactionIdBase64 ?? Guid.NewGuid().ToBase64Unpadded();
            Options = options;
            CommandCreationTicks = SystemTime.UtcNow.Ticks;
        }

        [Conditional("DEBUG")]
        private static void AssertDatabaseName(string databaseName)
        {
            if (ShardHelper.IsShardName(databaseName))
                throw new InvalidOperationException($"Cannot use '{nameof(ClusterTransactionCommand)}' with a sharded database ('{databaseName}').");
        }

        internal static void ValidateCommands(ArraySegment<BatchRequestParser.CommandData> parsedCommands, bool disableAtomicDocumentWrites, bool disallowControlCharacters)
        {
            foreach (var document in parsedCommands)
            {
                switch (document.Type)
                {
                    case CommandType.CompareExchangePUT:
                        if (disallowControlCharacters)
                            DocumentIdWorker.CheckAndThrowContainsControlCharacters(document.Id, "Compare Exchange Key");
                        goto case CommandType.CompareExchangeDELETE;
                    case CommandType.CompareExchangeDELETE:
                        if (disableAtomicDocumentWrites == false)
                        {
                            if (ClusterWideTransactionHelper.IsAtomicGuardKey(document.Id, out _))
                                throw new CompareExchangeInvalidKeyException($"You cannot manipulate the atomic guard '{document.Id}' via the cluster-wide session");
                        }
                        break;
                    case CommandType.PUT:
                        if (disallowControlCharacters)
                            DocumentIdWorker.CheckAndThrowContainsControlCharacters(document.Id, "Document ID");
                        
                        if (document.SeenAttachments)
                            throw new NotSupportedException($"The document {document.Id} has attachments, this is not supported in cluster wide transaction.");

                        if (document.SeenCounters)
                            throw new NotSupportedException($"The document {document.Id} has counters, this is not supported in cluster wide transaction.");

                        if (document.SeenTimeSeries)
                            throw new NotSupportedException($"The document {document.Id} has time series, this is not supported in cluster wide transaction.");
                        
                        break;
                    case CommandType.DELETE:
                        break;

                    default:
                        throw new ArgumentOutOfRangeException($"The command type {document.Type} is not supported in cluster transaction.");
                }
            }
        }

        private static void ClusterCommandValidation(ClusterTransactionDataCommand command, char identityPartsSeparator)
        {
            if (string.IsNullOrWhiteSpace(command.Id))
                throw new RachisApplyException($"In {nameof(ClusterTransactionDataCommand)} document id cannot be null, empty or white spaces as part of cluster transaction. " +
                                               $"{nameof(command.Type)}:({command.Type}), {nameof(command.Index)}:({command.Index})");

            var lastChar = command.Id[^1];
            if (lastChar == identityPartsSeparator || lastChar == '|')
                throw new RachisApplyException($"Document id {command.Id} cannot end with '|' or '{identityPartsSeparator}' as part of cluster transaction");
        }

        public List<ClusterTransactionErrorInfo> ExecuteCompareExchangeCommands(string clusterTransactionId, ClusterOperationContext context, long index, Table items)
        {
            if (Options?.DisableAtomicDocumentWrites == false)
                EnsureAtomicDocumentWrites(clusterTransactionId, context, items, index);

            if (ClusterCommands == null || ClusterCommands.Count == 0)
                return null;

            var toExecute = new List<CompareExchangeCommandBase>(ClusterCommands.Count);
            var errors = new List<ClusterTransactionErrorInfo>();

            foreach (var clusterCommand in ClusterCommands)
            {
                long current;
                switch (clusterCommand.Type)
                {
                    case CommandType.CompareExchangePUT:
                        var put = new AddOrUpdateCompareExchangeCommand(DatabaseName, clusterCommand.Id, clusterCommand.Document, clusterCommand.Index, context, null);
                        put.CurrentTicks = CommandCreationTicks;
                        if (put.Validate(context, items, out current) == false)
                        {
                            errors.Add(GenerateErrorInfo(clusterCommand, current));
                            continue;
                        }
                        toExecute.Add(put);
                        break;
                    case CommandType.CompareExchangeDELETE:
                        var delete = new RemoveCompareExchangeCommand(DatabaseName, clusterCommand.Id, clusterCommand.Index, context, null);
                        if (delete.Validate(context, items, out current) == false)
                        {
                            errors.Add(GenerateErrorInfo(clusterCommand, current, delete: true));
                            continue;
                        }
                        toExecute.Add(delete);
                        break;
                    default:
                        throw new RachisApplyException(
                            $"Invalid cluster command detected: {clusterCommand.Type}! Only " +
                            "CompareExchangePUT and CompareExchangeDELETE are supported.");
                }
            }

            if (errors.Count > 0)
            {
                return errors;
            }

            foreach (var command in toExecute)
            {
                command.Execute(context, items, index);
            }

            return null;
        }

        private static ClusterTransactionErrorInfo GenerateErrorInfo(ClusterTransactionDataCommand clusterCommand, long actualIndex, bool delete = false)
        {
            var msg = $"Concurrency check failed for {(delete ? "deleting" : "putting")} the key '{clusterCommand.Id}'. " +
                      $"Requested index: {clusterCommand.Index}, actual index: {actualIndex}";

            var type = ViolationOnType.CompareExchange;

            if (clusterCommand.Error != null)
            {
                msg = $"{clusterCommand.Error}{Environment.NewLine}{msg}";
                type = ViolationOnType.Document;
            }

            return new ClusterTransactionErrorInfo
            {
                Message = msg,
                Violation = new ConcurrencyViolation
                {
                    Id = clusterCommand.Id,
                    Actual = actualIndex,
                    Expected = clusterCommand.Index,
                    Type = type
                }
            };
        }

        // A put over an expired value is accepted whatever index it expects, but it is written only if the index matches.
        // The returned commands remove the values that would block such puts, they have to be applied before this transaction.
        // The apply code itself must not be changed for that, otherwise the nodes of a mixed version cluster would store different values.
        public List<RemoveCompareExchangeCommand> GetExpiredCompareExchangeValuesToRemove(ClusterOperationContext context)
        {
            var toRemove = new List<RemoveCompareExchangeCommand>();
            var items = context.Transaction.InnerTransaction.OpenTable(ClusterStateMachine.CompareExchangeSchema, ClusterStateMachine.CompareExchange);

            foreach (var command in ClusterCommands.Concat(DatabaseCommands))
            {
                string key;
                long index;
                switch (command.Type)
                {
                    case CommandType.CompareExchangePUT:
                        (key, index) = (command.Id, command.Index);
                        break;
                    case CommandType.PUT when Options.DisableAtomicDocumentWrites == false:
                        (key, index) = GetAtomicGuard(command.Id, command.ChangeVector, ClusterTransactionId);
                        break;
                    default:
                        continue;
                }

                var put = new AddOrUpdateCompareExchangeCommand(DatabaseName, key, command.Document, index, context, null)
                {
                    CurrentTicks = CommandCreationTicks
                };

                if (put.Validate(context, items, out var current) && current != index && current != CompareExchangeCommandBase.InvalidIndexValue)
                    toRemove.Add(new RemoveCompareExchangeCommand(DatabaseName, key, current, contextToReturnResult: null, RaftIdGenerator.DontCareId));
            }

            return toRemove;
        }

        private static (string Key, long Index) GetAtomicGuard(string docId, string changeVector, string clusterTransactionId)
        {
            return (ClusterWideTransactionHelper.GetAtomicGuardKey(docId), ChangeVectorUtils.GetEtagById(changeVector, clusterTransactionId));
        }

        private void EnsureAtomicDocumentWrites(string clusterTransactionId, ClusterOperationContext context, Table items, long index)
        {
            if (SerializedDatabaseCommands == null)
                return;

            if (SerializedDatabaseCommands.TryGet(nameof(DatabaseCommands), out BlittableJsonReaderArray commands) == false)
                return;

            ClusterCommands ??= new List<ClusterTransactionDataCommand>();
            foreach (BlittableJsonReaderObject dbCmd in commands)
            {
                var cmdType = dbCmd[nameof(ClusterTransactionDataCommand.Type)].ToString();
                var docId = dbCmd[nameof(ClusterTransactionDataCommand.Id)].ToString();
                var changeVector = dbCmd[nameof(ClusterTransactionDataCommand.ChangeVector)]?.ToString();
                var (atomicGuardKey, changeVectorIndex) = GetAtomicGuard(docId, changeVector, clusterTransactionId);

                if (FromBackup)
                    changeVectorIndex = GetCurrentIndex(context, items, atomicGuardKey) ?? 0;

                var clusterTransactionDataCommand = new ClusterTransactionDataCommand
                {
                    Id = atomicGuardKey,
                    Index = changeVectorIndex,
                    Error = $"Guard compare exchange value '{atomicGuardKey}' index does not match the transaction index's {changeVectorIndex} change vector on {docId}"
                };

                switch (cmdType)
                {
                    case nameof(CommandType.PUT):
                        clusterTransactionDataCommand.Type = CommandType.CompareExchangePUT;

                        var dynamicJsonValue = new DynamicJsonValue
                        {
                            [Constants.CompareExchange.ObjectFieldName] = new DynamicJsonValue { ["Id"] = docId }
                        };

                        if (dbCmd.TryGet(nameof(ClusterTransactionDataCommand.Document), out BlittableJsonReaderObject document)
                            && document.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata)
                            && metadata.TryGet(Constants.Documents.Metadata.Expires, out LazyStringValue expires))
                        {
                            dynamicJsonValue[Constants.Documents.Metadata.Key] = new DynamicJsonValue { [Constants.Documents.Metadata.Expires] = expires };
                        }

                        clusterTransactionDataCommand.Document = context.ReadObject(dynamicJsonValue, "cmp-xchg-content");
                        break;
                    case nameof(CommandType.DELETE):
                        if (changeVector == null)
                        {
                            var current = GetCurrentIndex(context, items, atomicGuardKey);
                            if (current == null)
                                continue; // trying to delete non-existing key

                            clusterTransactionDataCommand.Index = current.Value;
                        }
                        clusterTransactionDataCommand.Type = CommandType.CompareExchangeDELETE;
                        break;
                    default:
                        throw new ArgumentOutOfRangeException();
                }

                ClusterCommands.Add(clusterTransactionDataCommand);
            }
        }

        private unsafe long? GetCurrentIndex(ClusterOperationContext context, Table items, string key)
        {
            using (Slice.From(context.Allocator, CompareExchangeKey.GetStorageKey(DatabaseName, key), out Slice keySlice))
            {
                if (items.ReadByKey(keySlice, out var reader))
                    return *(long*)reader.Read((int)ClusterStateMachine.CompareExchangeTable.Index, out var _);
            }

            return null;
        }
        
        private struct CommandsPerShard
        {
            private readonly RawDatabaseRecord _record;
            private readonly long _index;
            private readonly ClusterTransactionOptions _options;
            private long _initialCount;
            private readonly Dictionary<int, List<SingleCommandForShard>> _commands;
            private int _processed = 0;
            public CommandsPerShard(RawDatabaseRecord record, long index, ClusterTransactionOptions options, long initialCount)
            {
                _record = record;
                _index = index;
                _options = options;
                _initialCount = initialCount;
                _commands = new Dictionary<int, List<SingleCommandForShard>>();
            }

            public void Add(string id, BlittableJsonReaderObject command, int shardNumber)
            {
                if (_commands.TryGetValue(shardNumber, out List<SingleCommandForShard> list) == false)
                {
                    list = _commands[shardNumber] = new List<SingleCommandForShard>();
                }

                list.Add(new SingleCommandForShard
                {
                    OriginalPosition = _processed,
                    Id = id,
                    Command = command,
                    ShardNumber = shardNumber,
                });

                _processed++;
            }

            public IEnumerable<(BlittableJsonReaderObject Command, long Size)> BuildCommandsPerShard(JsonOperationContext context)
            {
                foreach (var commands in _commands)
                {
                    var shardNumber = commands.Key;

                    var cmd = context.ReadObject(
                        new DynamicJsonValue
                        {
                            [nameof(SingleClusterDatabaseCommand.ShardNumber)] = shardNumber,
                            [nameof(DatabaseCommands)] = commands.Value.Select(c => c.Command),
                            [nameof(Options)] = _options.ToJson()
                        }, "serialized-database-commands");

                    using (cmd)
                    {
                        yield return (cmd, commands.Value.Count);
                    }
                }
            }

            public DynamicJsonArray Results()
            {
                var array = new DynamicJsonValue[_processed];
                foreach (var commands in _commands)
                {
                    foreach (var singleCommand in commands.Value)
                    {
                        array[singleCommand.OriginalPosition] = GetCommandResult(singleCommand.Command, singleCommand.Id, commands.Key);
                    }
                }
               
                return new DynamicJsonArray(array);
            }

            public DynamicJsonValue GetCommandResult(
                BlittableJsonReaderObject command,
                string id,
                int shardNumber)
            {
                return ClusterTransactionCommand.GetCommandResult(command,
                    id,
                    ref _initialCount,
                    _options.DisableAtomicDocumentWrites,
                    _index,
                    _record.Sharding.Shards[shardNumber].DatabaseTopologyIdBase64,
                    _record.GetClusterTransactionId());
            }

            private struct SingleCommandForShard
            {
                public int OriginalPosition;
                public BlittableJsonReaderObject Command;
                public string Id;
                public int ShardNumber;
            }
        }

        private static DynamicJsonValue GetCommandResult(
            BlittableJsonReaderObject command,
            string id,
            ref long initialCount,
            bool? disableAtomicDocumentWrites,
            long index,
            string databaseTopologyIdBase64,
            string clusterTransactionId)
        {
            if (command.TryGet(nameof(ClusterTransactionDataCommand.Type), out string type) == false)
                throw new InvalidOperationException($"Got command with no type defined: {command}");

            var result = new DynamicJsonValue
            {
                [nameof(ICommandData.Type)] = type, 
                [Constants.Documents.Metadata.LastModified] = DateTime.UtcNow,
            };

            switch (type)
            {
                case nameof(CommandType.PUT):
                    if (command.TryGet(nameof(ClusterTransactionDataCommand.Document), out BlittableJsonReaderObject document)
                        && document.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata)
                        && metadata.TryGet(Constants.Documents.Metadata.Flags, out DocumentFlags flags))
                    {
                        result[Constants.Documents.Metadata.Flags] = flags | DocumentFlags.FromClusterTransaction;
                    }

                    result[Constants.Documents.Metadata.Id] = id;
                    break;
                case nameof(CommandType.DELETE):
                    result[Constants.Documents.Metadata.IdProperty] = id;
                    break;
                default:
                    throw new InvalidOperationException(
                        $"Database cluster transaction command type can be {CommandType.PUT} or {CommandType.DELETE} but got {type}");
            }


            var changeVector = ChangeVectorUtils.GetClusterWideChangeVector(databaseTopologyIdBase64, ++initialCount, disableAtomicDocumentWrites == false, index,
                clusterTransactionId);

            result[Constants.Documents.Metadata.ChangeVector] = changeVector;
            return result;
        }

        public DynamicJsonArray SaveCommandsBatch(ClusterOperationContext context, RawDatabaseRecord rawRecord, long index)
        {
            var result = new DynamicJsonArray();

            if (HasDocumentsInTransaction == false)
                return result;

            var items = context.Transaction.InnerTransaction.OpenTable(ClusterStateMachine.TransactionCommandsSchema, ClusterStateMachine.TransactionCommands);
            var commandsCountPerDatabase = context.Transaction.InnerTransaction.ReadTree(ClusterStateMachine.TransactionCommandsCountPerDatabase);

            if (SerializedDatabaseCommands == null)
                return result;

            if (SerializedDatabaseCommands.TryGet(nameof(DatabaseCommands), out BlittableJsonReaderArray commands) == false)
                throw new InvalidOperationException($"Cluster {nameof(SerializedDatabaseCommands)} don't include the actual commands : {SerializedDatabaseCommands}");
            
            var prevCount = GetPrevCount(context, commandsCountPerDatabase, rawRecord.DatabaseName);

            if (rawRecord.IsSharded)
            {
                var perShard = new CommandsPerShard(rawRecord, index, Options, prevCount);

                foreach (BlittableJsonReaderObject command in commands)
                {
                    if (command.TryGet(nameof(ClusterTransactionDataCommand.Id), out string id) == false)
                        throw new InvalidOperationException($"Got cluster transaction database command without an id: {command}");

                    var shardNumber = ShardHelper.GetShardNumberFor(rawRecord.Sharding, context, id);
                    perShard.Add(id, command, shardNumber);
                }

                foreach (var (command, size) in perShard.BuildCommandsPerShard(context))
                {
                    SaveCommandBatch(context, index, rawRecord.DatabaseName, commandsCountPerDatabase, items, command, size);
                }

                return perShard.Results();
            }

            var clusterTransactionCommand = context.ReadObject(SerializedDatabaseCommands, "serialized-tx-commands");
            foreach (BlittableJsonReaderObject command in commands)
            {
                if (command.TryGet(nameof(ClusterTransactionDataCommand.Id), out string id) == false)
                    throw new InvalidOperationException($"Got cluster transaction database command without an id: {command}");

                var dataCmdRes = GetCommandResult(command, id, ref prevCount, Options.DisableAtomicDocumentWrites, index, rawRecord.Topology.DatabaseTopologyIdBase64,
                    rawRecord.GetClusterTransactionId());
                result.Add(dataCmdRes);
            }

            SaveCommandBatch(context, index, DatabaseName, commandsCountPerDatabase, items, clusterTransactionCommand, DatabaseCommandsCount);

            return result;
        }

        internal static long GetPrevCount(ClusterOperationContext context, Tree commandsCountPerDatabase, string databaseName)
        {
            using (GetPrefix(context, databaseName, out var databaseSlice))
            {
                return commandsCountPerDatabase.ReadInt64(databaseSlice) ?? 0;
            }
        }

        private unsafe void SaveCommandBatch(ClusterOperationContext context, long index, string databaseName, Tree commandsCountPerDatabase, Table items,
            BlittableJsonReaderObject commands, long commandsCount)
        {
            using (GetPrefix(context, databaseName, out var databaseSlice))
            {
                var prevCount = commandsCountPerDatabase.ReadInt64(databaseSlice) ?? 0;
                using (GetPrefix(context, databaseName, out var prefixSlice, prevCount))
                using (items.Allocate(out TableValueBuilder tvb))
                {
                    tvb.Add(prefixSlice.Content.Ptr, prefixSlice.Size);
                    tvb.Add(commands.BasePointer, commands.Size);
                    tvb.Add(index);
                    items.Insert(tvb);
                }
                using (commandsCountPerDatabase.DirectAdd(databaseSlice, sizeof(long), out var ptr))
                    *(long*)ptr = prevCount + commandsCount;
            }
        }

        public bool HasDocumentsInTransaction => SerializedDatabaseCommands != null && DatabaseCommandsCount != 0;

        public enum TransactionCommandsColumn
        {
            // Database, Separator, PrevCount
            Key,
            Commands,
            RaftIndex,
        }

        public static SingleClusterDatabaseCommand ReadFirstClusterTransaction(ClusterOperationContext context, string database)
        {
            var items = context.Transaction.InnerTransaction.OpenTable(ClusterStateMachine.TransactionCommandsSchema, ClusterStateMachine.TransactionCommands);
            using (GetPrefix(context, database, out var prefixSlice))
            {
                if (items.SeekOnePrimaryKeyPrefix(prefixSlice, out var reader) == false)
                    return null;

                return ReadCommand(context, reader);
            }
        }

        public static unsafe long? ReadFirstClusterTransactionPreviousCount(ClusterOperationContext context, string database)
        {
            var items = context.Transaction.InnerTransaction.OpenTable(ClusterStateMachine.TransactionCommandsSchema, ClusterStateMachine.TransactionCommands);
            using (GetPrefix(context, database, out var prefixSlice))
            {
                if (items.SeekOnePrimaryKeyPrefix(prefixSlice, out var reader) == false)
                    return null;

                var keyPtr = reader.Read((int)TransactionCommandsColumn.Key, out var size);
                return Bits.SwapBytes(*(long*)(keyPtr + size - sizeof(long)));
            }
        }

        public const byte Separator = 30;

        public static unsafe bool DeleteCommands<TTransaction>(TransactionOperationContext<TTransaction> context, string database, long upToCommandCount)
            where TTransaction : RavenTransaction
        {
            var items = context.Transaction.InnerTransaction.OpenTable(ClusterStateMachine.TransactionCommandsSchema, ClusterStateMachine.TransactionCommands);

            using (GetPrefix(context, database, out var prefixSlice))
            {
                return items.DeleteByPrimaryKeyPrefix(prefixSlice, shouldAbort: (tvb) =>
                {
                    var value = tvb.Reader.Read((int)ClusterTransactionCommand.TransactionCommandsColumn.Key, out var size);
                    var prevCommandsCount = Bits.SwapBytes(*(long*)(value + size - sizeof(long)));
                    return prevCommandsCount > upToCommandCount;
                });
            }
        }

        public static unsafe ByteStringContext.InternalScope GetPrefix<TTransaction>(TransactionOperationContext<TTransaction> context, string database, out Slice prefixSlice, long? prevCount = null)
            where TTransaction : RavenTransaction
        {
            var maxSize = database.GetUtf8MaxSize() + sizeof(byte);
            if (prevCount.HasValue)
                maxSize += sizeof(long);

            var lowerBufferSize = database.Length * sizeof(char);


            var scope = context.Allocator.Allocate(maxSize + lowerBufferSize, out var prefixBuffer);
            try
            {

                fixed (char* pDb = database)
                {
                    var lowerBufferStart = (char*)(prefixBuffer.Ptr + maxSize);
                    for (int i = 0; i < database.Length; i++)
                    {
                        lowerBufferStart[i] = char.ToLowerInvariant(pDb[i]);
                    }

                    var dbLen = Encoding.UTF8.GetBytes(lowerBufferStart, database.Length, prefixBuffer.Ptr, prefixBuffer.Length);
                    prefixBuffer.Ptr[dbLen] = Separator;
                    var actualSize = dbLen + 1;
                    if (prevCount.HasValue)
                    {
                        *(long*)(prefixBuffer.Ptr + actualSize) = Bits.SwapBytes(prevCount.Value);
                        actualSize += sizeof(long);
                    }
                    prefixBuffer.Truncate(actualSize);
                    prefixSlice = new Slice(prefixBuffer);
                    return scope;
                }
            }
            catch
            {
                scope.Dispose();
                throw;
            }
        }

        // 'startAfter' is exclusive, so we seek after (fromCount - 1) to include the command at exactly 'fromCount' (counts are discrete).
        // For fromCount null/0 there is nothing to skip: return an empty slice (seek from the database start) and a no-op scope.
        private static ByteStringContext.InternalScope GetStartAfterPrefix<TTransaction>(TransactionOperationContext<TTransaction> context, string database, long? fromCount, out Slice startAfter)
            where TTransaction : RavenTransaction
        {
            if (fromCount is > 0)
                return GetPrefix(context, database, out startAfter, fromCount.Value - 1);

            startAfter = Slices.Empty;
            return default;
        }

        public sealed class SingleClusterDatabaseCommand : IDynamicJson, IDisposable
        {
            public ClusterTransactionOptions Options;
            public List<ClusterTransactionDataCommand> Commands;
            public long Index;
            public long PreviousCount;
            public string Database;
            public int? ShardNumber;

            public bool Processed;

            public DynamicJsonValue ToJson()
            {
                return new DynamicJsonValue
                {
                    [nameof(Database)] = Database,
                    [nameof(PreviousCount)] = PreviousCount,
                    [nameof(Index)] = Index,
                    [nameof(Options)] = Options.ToJson(),
                    [nameof(Commands)] = new DynamicJsonArray(Commands),
                    [nameof(ShardNumber)] = ShardNumber
                };
            }

            public void Dispose()
            {
                if (Commands is { Count: > 0 })
                {
                    foreach (var command in Commands)
                    {
                        command.Dispose();
        }
                }
            }
        }

        public static SingleClusterDatabaseCommand ReadSingleCommand(ClusterOperationContext context, string database, long? fromCount)
        {
            var lowerDb = database.ToLowerInvariant();
            var items = context.Transaction.InnerTransaction.OpenTable(ClusterStateMachine.TransactionCommandsSchema, ClusterStateMachine.TransactionCommands);
            using (GetPrefix(context, database, out Slice prefixSlice, fromCount))
            {
                var commandsBulk = items.SeekByPrimaryKey(prefixSlice, 0);
                foreach (var command in commandsBulk)
                {
                    var reader = command.Reader;
                    var result = ReadCommand(context, reader);
                    if (result == null)
                        return null;
                    if (result.Database != lowerDb) // beware of reading commands of other databases.
                        continue;
                    if (result.PreviousCount < fromCount)
                        continue;
                    return result;
                }

                return null;
            }
        }


        public static IEnumerable<SingleClusterDatabaseCommand> ReadCommandsBatch<TTransaction>(TransactionOperationContext<TTransaction> context, string database, long? fromCount, long? lastCompletedClusterTransactionIndex = null, long take = 128, long maxBytesToRead = long.MaxValue)
            where TTransaction : RavenTransaction
        {
            var lowerDb = database.ToLowerInvariant();
            var items = context.Transaction.InnerTransaction.OpenTable(ClusterStateMachine.TransactionCommandsSchema, ClusterStateMachine.TransactionCommands);

            using (GetPrefix(context, database, out Slice databasePrefix))
            using (GetStartAfterPrefix(context, database, fromCount, out var startAfter))
            {
                var readSize = 0;
                var commandsBulk = items.SeekByPrimaryKeyPrefix(databasePrefix, startAfter, 0);
                foreach (var command in commandsBulk)
                {
                    if (take <= 0)
                        yield break;

                    var reader = command.Value.Reader;
                    var result = ReadCommand(context, reader);
                    if (result == null)
                        yield break;

                    Debug.Assert(result.Database == lowerDb);
                    Debug.Assert(fromCount == null || result.PreviousCount >= fromCount);

                    if (result.Database != lowerDb)
                    {
                        // beware of reading commands of other databases.
                        result.Dispose();
                        continue;
                    }

                    if (result.PreviousCount < fromCount)
                    {
                        result.Dispose();
                        continue;
                    }

                    if (lastCompletedClusterTransactionIndex.HasValue && result.Index <= lastCompletedClusterTransactionIndex)
                    {
                        result.Dispose();
                        continue;
                    }

                    take--;
                    yield return result;

                    readSize += reader.Size;
                    if (readSize > maxBytesToRead)
                        yield break;
                }
            }
        }

        private static unsafe SingleClusterDatabaseCommand ReadCommand<TTransaction>(TransactionOperationContext<TTransaction> context, TableValueReader reader)
            where TTransaction : RavenTransaction
        {
            var ptr = reader.Read((int)TransactionCommandsColumn.Commands, out var size);
            if (ptr == null)
                return null;

            using var blittable = new BlittableJsonReaderObject(ptr, size, context);
            blittable.TryGet(nameof(DatabaseCommands), out BlittableJsonReaderArray array);

            ClusterTransactionOptions options = null;
            if (blittable.TryGet(nameof(Options), out BlittableJsonReaderObject blittableOptions))
            {
                options = JsonDeserializationServer.ClusterTransactionOptions(blittableOptions);
            }

            var index = *(long*)reader.Read((int)TransactionCommandsColumn.RaftIndex, out _);
            var keyPtr = reader.Read((int)TransactionCommandsColumn.Key, out size);
            var database = Encoding.UTF8.GetString(keyPtr, size - sizeof(long) - 1);

            var databaseCommands = new List<ClusterTransactionDataCommand>();
            foreach (BlittableJsonReaderObject blittableCommand in array)
            {
                var cmd = JsonDeserializationServer.ClusterTransactionDataCommand(blittableCommand);
                cmd.Document = cmd.Document?.CloneOnTheSameContext(); // we need to get it out of the array
                databaseCommands.Add(cmd);
            }

            blittable.TryGet(nameof(SingleClusterDatabaseCommand.ShardNumber), out int? shardNumber);

            return new SingleClusterDatabaseCommand
            {
                Options = options,
                Commands = databaseCommands,
                Index = index,
                PreviousCount = Bits.SwapBytes(*(long*)(keyPtr + size - sizeof(long))),
                Database = database,
                ShardNumber = shardNumber
            };
        }

        public override object FromRemote(object remoteResult)
        {
            if (remoteResult is BlittableJsonReaderObject bjro)
            {
                return GetResults(bjro);
            }

            if (remoteResult is BlittableJsonReaderArray bjra)
            {
                return GetErrors(bjra);
            }

            return base.FromRemote(remoteResult);
        }

        internal static ClusterTransactionResult GetResults(BlittableJsonReaderObject bjro)
        {
            var results = new ClusterTransactionResult();
            if (bjro.TryGet(nameof(ClusterTransactionResult.GeneratedResult), out BlittableJsonReaderArray bjra))
                results.GeneratedResult = GetGeneratedResults(bjra);

            return results;
        }

        private static DynamicJsonArray GetGeneratedResults(BlittableJsonReaderArray bjra)
        {
            var array = new DynamicJsonArray();

            if (bjra != null)
            {
                foreach (BlittableJsonReaderObject item in bjra)
                {
                    array.Add(ToDynamicJsonValue(item));
                }
            }

            return array;
        }

        private static DynamicJsonValue ToDynamicJsonValue(BlittableJsonReaderObject bjro)
        {
            var djv = new DynamicJsonValue();

            if (bjro.TryGet(nameof(ICommandData.Type), out string type) == false)
                throw new InvalidOperationException("Database cluster transaction command must have a type");
            djv[nameof(ICommandData.Type)] = type;

            if (bjro.TryGet(Constants.Documents.Metadata.LastModified, out string lastModified) == false)
                throw new InvalidOperationException($"Database cluster transaction {type} command must have a LastModified property");
            djv[Constants.Documents.Metadata.LastModified] = lastModified;

            switch (type)
            {
                case nameof(CommandType.PUT):
                    if (bjro.TryGet(Constants.Documents.Metadata.Flags, out string flags))
                        djv[Constants.Documents.Metadata.Flags] = flags;

                    if (bjro.TryGet(Constants.Documents.Metadata.Id, out string id) == false)
                        throw new InvalidOperationException("Database cluster transaction Put command must have an id");
                    djv[Constants.Documents.Metadata.Id] = id;
                    break;
                case nameof(CommandType.DELETE):
                    if (bjro.TryGet(Constants.Documents.Metadata.IdProperty, out string idProp) == false)
                        throw new InvalidOperationException("Database cluster transaction Delete command must have an id");
                    djv[Constants.Documents.Metadata.IdProperty] = idProp;
                    break;
                default:
                    throw new InvalidOperationException(
                        $"Database cluster transaction command type can be {CommandType.PUT} or {CommandType.DELETE} but got {type}");
            }

            if (bjro.TryGet(Constants.Documents.Metadata.ChangeVector, out string changeVector) == false)
                throw new InvalidOperationException($"Database cluster transaction {type} command must have a changeVector");
            djv[Constants.Documents.Metadata.ChangeVector] = changeVector;

            return djv;
        }

        private static List<ClusterTransactionErrorInfo> GetErrors(BlittableJsonReaderArray array)
        {
            var errors = new List<ClusterTransactionErrorInfo>();
            foreach (var o in array)
            {
                if (o is not BlittableJsonReaderObject blittable)
                    continue;

                errors.Add(ToClusterTransactionErrorInfo(blittable));
            }
            return errors;
        }

        private static ClusterTransactionErrorInfo ToClusterTransactionErrorInfo(BlittableJsonReaderObject bjro)
        {
            var current = new ConcurrencyViolation();
            var errorInfo = new ClusterTransactionErrorInfo { Violation = current };
            bjro.TryGet(nameof(ClusterTransactionErrorInfo.Message), out errorInfo.Message);

            if (bjro.TryGet(nameof(ClusterTransactionErrorInfo.Violation), out BlittableJsonReaderObject violation) == false)
                return errorInfo;

            if (violation.TryGet(nameof(ConcurrencyViolation.Id), out string id))
                current.Id = id;

            if (violation.TryGet(nameof(ConcurrencyViolation.Type), out ViolationOnType type))
                current.Type = type;

            if (violation.TryGet(nameof(ConcurrencyViolation.Expected), out long expected))
                current.Expected = expected;

            if (violation.TryGet(nameof(ConcurrencyViolation.Actual), out long actual))
                current.Actual = actual;

            return errorInfo;
        }

        public override string AdditionalDebugInformation(Exception exception)
        {
            return $"guid: {UniqueRequestId} {string.Join(", ", ClusterCommands.Select(c => $"({c.Id}, {c.Index})"))}";
        }

        public override DynamicJsonValue ToJson(JsonOperationContext context)
        {
            var djv = base.ToJson(context);
            djv[nameof(ClusterCommands)] = new DynamicJsonArray(ClusterCommands.Select(x => x.ToJson(context)));
            djv[nameof(SerializedDatabaseCommands)] = SerializedDatabaseCommands?.Clone(context);
            if (SerializedDatabaseCommands == null && DatabaseCommands.Count > 0)
            {
                var databaseCommands = new DynamicJsonValue
                {
                    [nameof(DatabaseCommands)] = new DynamicJsonArray(DatabaseCommands.Select(x => x.ToJson(context))),
                    [nameof(Options)] = Options.ToJson(),
                };
                djv[nameof(SerializedDatabaseCommands)] = context.ReadObject(databaseCommands, "read database commands");
            }
            djv[nameof(DatabaseName)] = DatabaseName;
            djv[nameof(DatabaseRecordId)] = DatabaseRecordId;
            djv[nameof(ClusterTransactionId)] = ClusterTransactionId;
            djv[nameof(DatabaseCommandsCount)] = DatabaseCommandsCount;
            djv[nameof(FromBackup)] = FromBackup;
            djv[nameof(CommandCreationTicks)] = CommandCreationTicks;

            return djv;
        }
    }
}

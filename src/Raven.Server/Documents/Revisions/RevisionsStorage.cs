using System;
using System.Buffers.Text;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using JetBrains.Annotations;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Client.ServerWide;
using Raven.Client.Util;
using Raven.Server.Documents.TransactionMerger.Commands;
using Raven.Server.Logging;
using Raven.Server.NotificationCenter;
using Raven.Server.NotificationCenter.Notifications;
using Raven.Server.NotificationCenter.Notifications.Details;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow;
using Sparrow.Binary;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Logging;
using Sparrow.Platform;
using Sparrow.Server;
using Sparrow.Server.Logging;
using Sparrow.Server.Utils;
using Voron;
using Voron.Data.Tables;
using Voron.Exceptions;
using Voron.Util.RateLimiting;
using static Raven.Server.Documents.DocumentsStorage;
using static Raven.Server.Documents.Schemas.Revisions;
using static Raven.Server.Documents.Schemas.Tombstones;
using static Voron.Data.Tables.Table;
using Constants = Raven.Client.Constants;
using Size = Sparrow.Size;
using Slices = Voron.Slices;
using Transaction = Voron.Impl.Transaction;

namespace Raven.Server.Documents.Revisions
{
    public partial class RevisionsStorage
    {
        public readonly TableSchema RevisionsSchema;
        public readonly TableSchema CompressedRevisionsSchema;
        public long SizeLimitInBytes = new Size(PlatformDetails.Is32Bits == false ? 32 : 2, SizeUnit.Megabytes).GetValue(SizeUnit.Bytes);

        public RevisionsConfiguration ConflictConfiguration;
        public const long NotDeletedRevisionMarker = 0;
        public readonly RevisionsOperations Operations;

        public RevisionsConfiguration Configuration { get; private set; }

        private readonly DocumentDatabase _database;
        private readonly DocumentsStorage _documentsStorage;
        private HashSet<string> _tableCreated = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        private readonly RavenLogger _logger;
        private static readonly TimeSpan MaxEnforceConfigurationSingleBatchTime = TimeSpan.FromSeconds(30);
        private readonly RevisionsCollectionConfiguration _emptyConfiguration = new RevisionsCollectionConfiguration { Disabled = true };

        public RevisionsStorage([NotNull] DocumentDatabase database, [NotNull] Transaction tx, [NotNull] TableSchema revisionsSchema, [NotNull] TableSchema compressedRevisionsSchema)
        {
            if (tx == null)
                throw new ArgumentNullException(nameof(tx));

            _database = database ?? throw new ArgumentNullException(nameof(database));
            _documentsStorage = _database.DocumentsStorage;

            RevisionsSchema = revisionsSchema ?? throw new ArgumentNullException(nameof(revisionsSchema));
            CompressedRevisionsSchema = compressedRevisionsSchema ?? throw new ArgumentNullException(nameof(compressedRevisionsSchema));

            _logger = database.Loggers.GetLogger<RevisionsStorage>();
            Operations = new RevisionsOperations(_database);
            ConflictConfiguration = new RevisionsConfiguration
            {
                Default = new RevisionsCollectionConfiguration
                {
                    MinimumRevisionsToKeep = 1024,
                    MaximumRevisionsToDeleteUponDocumentUpdate = 10 * 1024,
                    Disabled = false
                }
            };
            CreateTrees(tx);
        }

        public Table EnsureRevisionTableCreated(Transaction tx, CollectionName collection)
        {
            return EnsureRevisionTableCreated(tx, collection, out _);
        }

        public Table EnsureRevisionTableCreated(Transaction tx, CollectionName collection, out TableSchema revisionsSchema)
        {
            revisionsSchema = _database.DocumentsCompression.CompressRevisions ?
                CompressedRevisionsSchema :
                RevisionsSchema;

            return EnsureRevisionTableCreated(tx, collection, revisionsSchema);
        }

        internal Table EnsureRevisionTableCreated(Transaction tx, CollectionName collection, TableSchema schema)
        {
            var tableName = collection.GetTableName(CollectionTableType.Revisions);

            if (tx.IsWriteTransaction && _tableCreated.Contains(collection.Name) == false)
            {
                // RavenDB-11705: It is possible that this will revert if the transaction
                // aborts, so we must record this only after the transaction has been committed
                // note that calling the Create() method multiple times is a noop
                schema.Create(tx, tableName, 16);
                tx.LowLevelTransaction.OnDispose += _ =>
                {
                    if (tx.LowLevelTransaction.Committed == false)
                        return;

                    // not sure if we can _rely_ on the tx write lock here, so let's be safe and create
                    // a new instance, just in case
                    _tableCreated = new HashSet<string>(_tableCreated, StringComparer.OrdinalIgnoreCase)
                    {
                        collection.Name
                    };
                };
            }

            return tx.OpenTable(schema, tableName);
        }

        public void InitializeFromDatabaseRecord(DatabaseRecord dbRecord)
        {
            try
            {
                if (dbRecord.RevisionsForConflicts != null)
                    ConflictConfiguration.Default = dbRecord.RevisionsForConflicts;

                var revisions = dbRecord.Revisions;
                if (revisions == null || (revisions.Default == null && revisions.Collections.Count == 0))
                {
                    Configuration = null;
                    return;
                }

                if (revisions.Equals(Configuration))
                    return;

                Configuration = revisions;

                if (_logger.IsDebugEnabled)
                    _logger.Debug("Revisions configuration changed");
            }
            catch (Exception e)
            {
                const string message = "Failed to enable revisions for documents as the revisions configuration " +
                          "in the database record is missing or not valid.";

                _database.NotificationCenter.Add(AlertRaised.Create(
                    _database.Name,
                    $"Revisions error in {_database.Name}", message,
                    AlertReason.RevisionsConfigurationNotValid,
                    NotificationSeverity.Error,
                    _database.Name,
                    details: new ExceptionDetails(e)));

                if (_logger.IsErrorEnabled)
                    _logger.Error(message, e);
            }
        }

        private void CreateTrees(Transaction tx)
        {
            tx.CreateTree(RevisionsCountSlice);
            tx.CreateTree(ConflictRevisionsSlice);
            _documentsStorage.TombstonesSchema.Create(tx, RevisionsTombstonesSlice, 16);
        }

        public RevisionsCollectionConfiguration GetRevisionsConfiguration(string collection, DocumentFlags flags = DocumentFlags.None, bool deleteRevisionsWhenNoCofiguration = false)
        {
            if (Configuration != null)
            {
                if (Configuration.Collections != null &&
                    Configuration.Collections.TryGetValue(collection, out RevisionsCollectionConfiguration configuration))
                    return configuration;
            }

            if (flags.Contain(DocumentFlags.Resolved) || flags.Contain(DocumentFlags.Conflicted))
            {
                return ConflictConfiguration.Default;
            }

            if (Configuration?.Default != null && CollectionName.IsSystemCollection(collection) == false)
                return Configuration.Default;

            return deleteRevisionsWhenNoCofiguration ? ZeroConfiguration : _emptyConfiguration;
        }

        public bool ShouldVersionDocument(CollectionName collectionName, NonPersistentDocumentFlags nonPersistentFlags,
            BlittableJsonReaderObject existingDocument, BlittableJsonReaderObject document,
            DocumentsOperationContext context, string id,
            long? lastModifiedTicks,
            ref DocumentFlags documentFlags, out RevisionsCollectionConfiguration docConfiguration)
        {
            docConfiguration = GetRevisionsConfiguration(collectionName.Name, documentFlags);

            if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.FromReplication))
                return false;

            if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.SkipRevisionCreation))
                return false;

            if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.FromSmuggler))
            {
                if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.ByCountersUpdate))
                    return false;

                if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.ByAttachmentUpdate))
                    return false;

                if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.ByTimeSeriesUpdate))
                    return false;

                if (docConfiguration == ConflictConfiguration.Default || docConfiguration == _emptyConfiguration || docConfiguration.Disabled)
                    return false;
            }

            if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.Resolved))
                return true;

            if (docConfiguration == ConflictConfiguration.Default || docConfiguration == _emptyConfiguration)
            {
                // If comes from resolver (creating conflicted/resolved revision when resolving a conflict), and doc has no config, do not touch the revisions.
                if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.FromResolver))
                    return false;

                if (documentFlags.Contain(DocumentFlags.HasRevisions) == false) // If the doc has revisions but no config, do not touch the revisions
                    return false;
            }

            if (docConfiguration.Disabled)
                return false;

            if (docConfiguration.MinimumRevisionsToKeep == 0)
                return true;

            if (docConfiguration.MinimumRevisionAgeToKeep.HasValue && lastModifiedTicks.HasValue)
                return true;

            if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.SkipRevisionCreationForSmuggler))
            {
                // Smuggler is configured to avoid creating new revisions during import
                return false;
            }

            if (existingDocument == null)
            {
                // we are not going to create a revision if it's an import from v3
                // (since this import is going to import revisions as well)
                if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.LegacyHasRevisions))
                {
                    documentFlags |= DocumentFlags.HasRevisions;
                    return false;
                }

                return true;
            }

            if (documentFlags.Contain(DocumentFlags.Reverted))
                return true; // we always want to create a new version for a reverted document

            // compare the contents of the existing and the new document
            if (DocumentCompare.IsEqualTo(existingDocument, document, DocumentCompare.DocumentCompareOptions.Default) != DocumentCompareResult.NotEqual)
            {
                // no need to create a new revision, both documents have identical content
                return false;
            }

            return true;
        }

        public bool ShouldVersionOldDocument(DocumentsOperationContext context, DocumentFlags flags, BlittableJsonReaderObject oldDoc, ChangeVector changeVector, CollectionName collectionName)
        {
            if (oldDoc == null)
                return false; // no document to version

            if (flags.Contain(DocumentFlags.HasRevisions))
                return false; // version already exists

            if (flags.Contain(DocumentFlags.Resolved))
            {
                if (Configuration == null)
                    return false;
                var configuration = GetRevisionsConfiguration(collectionName.Name);

                if (configuration.Disabled)
                    return false;

                if (configuration.MinimumRevisionsToKeep == 0)
                    return false;

                using (BuildRevisionKey(context.Allocator, changeVector, out RevisionKey revisionKey))
                {
                    var table = EnsureRevisionTableCreated(context.Transaction.InnerTransaction, collectionName);
                    // True if we already versioned it with the a conflicted flag
                    // False if we didn't resolved the conflict locally

                    return (TryReadRevision(table, in revisionKey, out _) == false);
                }
            }

            return true;
        }

        internal bool IsExistingNewerTombstone(DocumentsOperationContext context, in RevisionTombstoneKey tombstoneKey, DocumentFlags flags, NonPersistentDocumentFlags nonPersistentFlags, long lastModifiedTicks)
        {
            if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.ForceRevisionCreation)) // creation of the ForceCreated revision after deletion of old revision with the same cv
                return false;

            var tombstoneTable = context.Transaction.InnerTransaction.OpenTable(_documentsStorage.TombstonesSchema, RevisionsTombstonesSlice);
            if (TryReadRevisionTombstone(tombstoneTable, in tombstoneKey, out var tvr))
            {
                var tombstoneFlags = TableValueToFlags((int)TombstoneTable.Flags, ref tvr);
                if (tombstoneFlags.Contain(DocumentFlags.Artificial | DocumentFlags.FromResharding))
                    return false;

                if (flags.Contain(DocumentFlags.ForceCreated) &&
                    nonPersistentFlags.Contain(NonPersistentDocumentFlags.FromReplication) &&
                    TableValueToDateTime((int)TombstoneTable.LastModified, ref tvr).Ticks < lastModifiedTicks)
                {
                    // The force-created revision created after deletion of old revision with the same cv, and then got by replication
                    return false;
                }

                return true;
            }

            return false;
        }

        public unsafe bool Put(DocumentsOperationContext context, string id, BlittableJsonReaderObject document,
            DocumentFlags flags, NonPersistentDocumentFlags nonPersistentFlags, ChangeVector changeVector, long lastModifiedTicks,
            RevisionsCollectionConfiguration configuration = null, CollectionName collectionName = null)
        {
            Debug.Assert(changeVector != null, "Change vector must be set");
            Debug.Assert(lastModifiedTicks != DateTime.MinValue.Ticks, "last modified ticks must be set");

            BlittableJsonReaderObject.AssertNoModifications(document, id, assertChildren: true);

            if (collectionName == null)
                collectionName = _database.DocumentsStorage.ExtractCollectionName(context, document);
            if (configuration == null)
                configuration = GetRevisionsConfiguration(collectionName.Name, flags);

            if (configuration.Disabled &&
                nonPersistentFlags.Contain(NonPersistentDocumentFlags.FromReplication) == false &&
                nonPersistentFlags.Contain(NonPersistentDocumentFlags.ForceRevisionCreation) == false &&
                nonPersistentFlags.Contain(NonPersistentDocumentFlags.FromSmuggler) == false)
                return false;

            using (BuildRevisionKeys(context, changeVector, id, out RevisionKeys keys))
            {
                if (IsExistingNewerTombstone(context, in keys.Tombstone, flags, nonPersistentFlags, lastModifiedTicks))
                    return false;

                var table = EnsureRevisionTableCreated(context.Transaction.InnerTransaction, collectionName);
                var revisionExists = TryReadRevision(table, in keys.Revision, out var tvr);

                if (revisionExists)
                {
                    MarkRevisionsAsConflictedIfNeeded(context, in keys, flags, tvr, table, changeVector);
                    return false;
                }

                // We want the revision's attachments to have a lower etag than the revision itself
                if (flags.Contain(DocumentFlags.HasAttachments) &&
                    flags.Contain(DocumentFlags.Revision) == false)
                {
                    _documentsStorage.AttachmentsStorage.RevisionAttachments(context, document, in keys, changeVector);
                }

                PutFromRevisionIfChangeVectorIsGreater(context, document, id, changeVector, lastModifiedTicks, flags, nonPersistentFlags);

                if (VerifyRevisionExists(table, in keys.Revision)) // we might create
                    return true;

                using var revision = AddCounterAndTimeSeriesSnapshotsIfNeeded(context, id, document.Clone(context));

                flags |= DocumentFlags.Revision;
                if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.ForceRevisionCreation))
                    flags |= DocumentFlags.ForceCreated;

                var etag = _database.DocumentsStorage.GenerateNextEtag();
                var newEtagSwapBytes = Bits.SwapBytes(etag);

                WriteRevisionTableRecord(context, table, in keys, new RevisionsTableRow
                {
                    EtagSwapBytes = newEtagSwapBytes,
                    DocumentPtr = revision.BasePointer,
                    DocumentSize = revision.Size,
                    Flags = flags,
                    DeletedEtagOrMarker = NotDeletedRevisionMarker,
                    LastModifiedTicks = lastModifiedTicks,
                    TransactionMarker = context.GetTransactionMarker(),
                    ResolvedField = flags.Contain(DocumentFlags.Resolved) ? (int)DocumentFlags.Resolved : 0,
                    FullChangeVector = changeVector
                }, isInsert: true);

                using (GetKeyPrefix(context, keys.Slices.LowerId, out Slice lowerIdPrefix))
                {
                    UpdateRevisionCountsByOne(context, flags, lowerIdPrefix, table, etag);
                    DeleteOldRevisions(context, table, lowerIdPrefix, collectionName, configuration, nonPersistentFlags, changeVector, lastModifiedTicks, documentDeleted: false, skipForceCreated: false);
                }
            }

            return true;
        }

        private BlittableJsonReaderObject AddCounterAndTimeSeriesSnapshotsIfNeeded(DocumentsOperationContext context, string id, BlittableJsonReaderObject document)
        {
            if (document.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata) == false)
                return document;

            if (metadata.TryGet(Constants.Documents.Metadata.Counters, out BlittableJsonReaderArray counterNames))
            {
                var djv = new DynamicJsonValue();
                for (var i = 0; i < counterNames.Length; i++)
                {
                    var counter = counterNames[i].ToString();
                    var val = _documentsStorage.CountersStorage.GetCounterValue(context, id, counter, capOnOverflow: true)?.Value;
                    if (val == null)
                        continue;
                    djv[counter] = val.Value;
                }

                metadata.Modifications = new DynamicJsonValue(metadata)
                {
                    [Constants.Documents.Metadata.RevisionCounters] = djv
                };

                metadata.Modifications.Remove(Constants.Documents.Metadata.Counters);
            }

            if (metadata.TryGet(Constants.Documents.Metadata.TimeSeries, out BlittableJsonReaderArray timeSeriesNames))
            {
                var djv = new DynamicJsonValue();
                for (var i = 0; i < timeSeriesNames.Length; i++)
                {
                    var name = timeSeriesNames[i].ToString();
                    var (count, start, end) = _documentsStorage.TimeSeriesStorage.Stats.GetStats(context, id, name);
                    Debug.Assert(start == default || start.Kind == DateTimeKind.Utc);

                    djv[name] = new DynamicJsonValue
                    {
                        ["Count"] = count,
                        ["Start"] = start,
                        ["End"] = end
                    };
                }

                metadata.Modifications ??= new DynamicJsonValue(metadata);

                metadata.Modifications[Constants.Documents.Metadata.RevisionTimeSeries] = djv;

                metadata.Modifications.Remove(Constants.Documents.Metadata.TimeSeries);

            }

            if (metadata.Modifications != null)
            {
                document.Modifications = new DynamicJsonValue(document)
                {
                    [Constants.Documents.Metadata.Key] = metadata
                };

                using (var old = document)
                {
                    return context.ReadObject(document, id, BlittableJsonDocumentBuilder.UsageMode.ToDisk);
                }
            }

            return document;
        }

        private void PutFromRevisionIfChangeVectorIsGreater(
            DocumentsOperationContext context,
            BlittableJsonReaderObject document,
            string id,
            ChangeVector changeVector,
            long lastModifiedTicks,
            DocumentFlags flags,
            NonPersistentDocumentFlags nonPersistentFlags,
            CollectionName collectionName = null)
        {
            if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.FromReplication) == false)
                return;

            if ((flags.Contain(DocumentFlags.Revision) || flags.Contain(DocumentFlags.DeleteRevision)) == false)
                return; // only revision can overwrite the document

            if (flags.Contain(DocumentFlags.Conflicted))
                return; // but, conflicted revision can't

            using (DocumentIdWorker.Compatibility.GetLowerIdSliceAndStorageKey(context, id, out var lowerId, out _))
            {
                var conflictStatus = ConflictsStorage.GetConflictStatusForDocument(context, id, changeVector, flags);
                if (conflictStatus != ConflictStatus.Update)
                    return; // Do not modify the document.

                if (flags.Contain(DocumentFlags.Resolved))
                {
                    _database.ReplicationLoader.ConflictResolver.SaveLocalAsRevision(context, id);
                }

                nonPersistentFlags |= NonPersistentDocumentFlags.SkipRevisionCreation;
                flags = flags.Strip(DocumentFlags.Revision | DocumentFlags.DeleteRevision) | DocumentFlags.HasRevisions;

                if (document == null)
                {
                    _documentsStorage.Delete(context, lowerId, id, null, lastModifiedTicks, changeVector, collectionName,
                        nonPersistentFlags, flags);
                    return;
                }

                using var reverted = RevertSnapshotFlags(context, document.CloneOnTheSameContext(), id);
                _documentsStorage.Put(context, id, null, reverted, lastModifiedTicks, changeVector,
                    null, flags, nonPersistentFlags);
            }
        }

        private static bool RevertSnapshotFlag(BlittableJsonReaderObject metadata, string snapshotFlag, string flag)
        {
            if (metadata.TryGet(snapshotFlag, out BlittableJsonReaderObject bjro) == false)
                return false;

            var names = bjro.GetPropertyNames();

            metadata.Modifications ??= new DynamicJsonValue(metadata);
            metadata.Modifications.Remove(snapshotFlag);
            var arr = new DynamicJsonArray();
            foreach (var name in names)
            {
                arr.Add(name);
            }

            metadata.Modifications[flag] = arr;

            return true;
        }

        private static bool StripSchedule(BlittableJsonReaderObject metadata, string schedule)
        {
            if (metadata.TryGet(schedule, out object _) == false)
                return false;

            metadata.Modifications ??= new DynamicJsonValue(metadata);
            metadata.Modifications.Remove(schedule);

            return true;
        }

        private static BlittableJsonReaderObject RevertSnapshotFlags(DocumentsOperationContext context, BlittableJsonReaderObject document, string documentId)
        {
            if (document.TryGet(Constants.Documents.Metadata.Key, out BlittableJsonReaderObject metadata) == false)
                return document;

            var metadataModified = RevertSnapshotFlag(metadata, Constants.Documents.Metadata.RevisionCounters, Constants.Documents.Metadata.Counters);
            metadataModified |= RevertSnapshotFlag(metadata, Constants.Documents.Metadata.RevisionTimeSeries, Constants.Documents.Metadata.TimeSeries);

            // a schedule recorded in a revision describes the moment that revision was taken, not the reverted
            // document - keeping it would expire, refresh or archive the document by a date that is already past
            metadataModified |= StripSchedule(metadata, Constants.Documents.Metadata.Expires);
            metadataModified |= StripSchedule(metadata, Constants.Documents.Metadata.Refresh);
            metadataModified |= StripSchedule(metadata, Constants.Documents.Metadata.ArchiveAt);

            if (metadataModified)
            {
                document.Modifications = new DynamicJsonValue(document)
                {
                    [Constants.Documents.Metadata.Key] = metadata
                };

                using (var old = document)
                    document = context.ReadObject(document, documentId, BlittableJsonDocumentBuilder.UsageMode.ToDisk);
            }

            return document;
        }

        public class DeleteOldRevisionsResult
        {
            public bool HasMore;
            public long PreviousCount;
            public long Remaining;
            public int Skip;
        }

        private DeleteOldRevisionsResult DeleteOldRevisions(DocumentsOperationContext context, Table table, Slice lowerIdPrefix, CollectionName collectionName,
            RevisionsCollectionConfiguration configuration, NonPersistentDocumentFlags nonPersistentFlags, ChangeVector changeVector, long lastModifiedTicks,
            bool documentDeleted, bool skipForceCreated, DocumentFlags flags = DocumentFlags.None)
        {
            var result = new DeleteOldRevisionsResult();
            result.PreviousCount = GetRevisionsCount(context, lowerIdPrefix);

            if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.FromReplication))
                return result;


            IEnumerable<Document> revisionsToDelete;
            var conflicted = false;

            if (configuration == ConflictConfiguration.Default
                     || configuration == ZeroConfiguration) // conflict revisions config
            {
                revisionsToDelete = GetRevisionsForConflict(context, table, lowerIdPrefix,
                    nonPersistentFlags, skipForceCreated, result.PreviousCount, documentDeleted, result);

                conflicted = true;
            }
            else if (documentDeleted && configuration.PurgeOnDelete) // doc is deleted or came from delete *and* configuration.PurgeOnDelete is true
            {
                revisionsToDelete = GetAllRevisions(context, table, lowerIdPrefix,
                    maxDeletesUponUpdate: null, shouldSkip: null, result);
            }
            else
            {
                revisionsToDelete = GetRevisionsForCollectionOrDefault(context, table, lowerIdPrefix,
                    configuration, result.PreviousCount,
                    stopWhenReachingAge: nonPersistentFlags.Contain(NonPersistentDocumentFlags.ByEnforceRevisionConfiguration) == false,
                    result);
            }

            var deleted = DeleteRevisionsInternal(context, table, lowerIdPrefix, collectionName, changeVector, lastModifiedTicks, revisionsToDelete, result, tombstoneFlags: flags);
            result.Remaining = result.PreviousCount - deleted;

            if (ShouldAddConflictRevisionNotification(conflicted, nonPersistentFlags, deleted))
            {
                var reason = ConflictRevisionsExceeded.ExceedingReason.MinimumRevisionsToKeep;
                if (ConflictConfiguration.Default.MinimumRevisionAgeToKeep.HasValue)
                    reason = ConflictRevisionsExceeded.ExceedingReason.MinimumRevisionAgeToKeep;

                _database.NotificationCenter.ConflictRevisionsExceeded.Add(new ConflictRevisionsExceeded.ConflictInfo(lowerIdPrefix.ToString(), reason, deleted, _database.Time.GetUtcNow()));
            }

            return result;
        }

        private static bool ShouldAddConflictRevisionNotification(bool conflicted, NonPersistentDocumentFlags nonPersistentFlags, long deleted)
        {
            return conflicted &&
                   nonPersistentFlags.Contain(NonPersistentDocumentFlags.ByEnforceRevisionConfiguration) == false &&
                   nonPersistentFlags.Contain(NonPersistentDocumentFlags.FromSmuggler) == false &&
                   deleted > 0;
        }

        public long DeleteRevisionsFor(DocumentsOperationContext context, string id, bool fromDelete = false)
        {
            using (DocumentIdWorker.GetLoweredIdSliceFromId(context, id, out Slice lowerId))
            using (GetKeyPrefix(context, lowerId, out Slice lowerIdPrefix))
            {
                var collectionName = GetCollectionFor(context, lowerIdPrefix);
                if (collectionName == null)
                {
                    if (_logger.IsInfoEnabled)
                        _logger.Info($"Tried to delete all revisions for '{id}' but no revisions found.");
                    return 0;
                }

                var table = EnsureRevisionTableCreated(context.Transaction.InnerTransaction, collectionName);
                var newEtag = _documentsStorage.GenerateNextEtag();
                var changeVector = _documentsStorage.GetNewChangeVector(context, newEtag);

                var lastModifiedTicks = _database.Time.GetUtcNow().Ticks;
                var configuration = GetRevisionsConfiguration(collectionName.Name, deleteRevisionsWhenNoCofiguration: true);

                if (fromDelete == false)
                {
                    var local = _documentsStorage.GetDocumentOrTombstone(context, lowerId, throwOnConflict: false);
                    fromDelete = local.Document == null && local.Tombstone != null;
                    Debug.Assert(local.Document != null || local.Tombstone != null);
                }

                var result = DeleteOldRevisions(context, table, lowerIdPrefix, collectionName, configuration,
                    NonPersistentDocumentFlags.None,
                    changeVector, lastModifiedTicks, fromDelete, skipForceCreated: false);

                return result.Remaining;
            }
        }

        public void DeleteRevisionsBefore(DocumentsOperationContext context, string collection, DateTime time)
        {
            var collectionName = new CollectionName(collection);
            var table = EnsureRevisionTableCreated(context.Transaction.InnerTransaction, collectionName);
            table.DeleteByPrimaryKey(Slices.BeforeAllKeys, deleted =>
            {
                var lastModified = TableValueToDateTime((int)RevisionsTable.LastModified, ref deleted.Reader);
                if (lastModified >= time)
                    return false;

                // We won't create tombstones here as it might create LOTS of tombstones
                // with the same transaction marker and the same change vector.

                using (TableValueToSlice(context, (int)RevisionsTable.LowerId, ref deleted.Reader, out Slice lowerId))
                using (GetKeyPrefix(context, lowerId, out Slice prefixSlice))
                {
                    var deletedFlags = TableValueToFlags((int)RevisionsTable.Flags, ref deleted.Reader);
                    var deletedRevisionEtag = TableValueToEtag((int)RevisionsTable.Etag, ref deleted.Reader);
                    UpdateRevisionCountsByOne(context, deletedFlags, prefixSlice, table, deletedRevisionEtag, increment: false);
                }

                return true;
            });
        }

        private unsafe CollectionName GetCollectionFor(DocumentsOperationContext context, Slice prefixSlice)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
            var tvr = table.SeekOneForwardFromPrefix(RevisionsSchema.Indexes[IdAndEtagSlice], prefixSlice);
            if (tvr == null)
                return null;

            var ptr = tvr.Reader.Read((int)RevisionsTable.Document, out int size);
            var data = new BlittableJsonReaderObject(ptr, size, context);

            return _documentsStorage.ExtractCollectionName(context, data);
        }

        public IEnumerable<string> GetCollections(Transaction transaction)
        {
            using (var it = transaction.LowLevelTransaction.RootObjects.Iterate(false))
            {
                it.SetRequiredPrefix(RevisionsPrefix);

                if (it.Seek(RevisionsPrefix) == false)
                    yield break;

                do
                {
                    var collection = it.CurrentKey.ToString();
                    yield return collection.Substring(RevisionsPrefix.Size);
                }
                while (it.MoveNext());
            }
        }

        private IEnumerable<Document> GetRevisionsForCollectionOrDefault(
            DocumentsOperationContext context, Table table,
            Slice prefixSlice,
            RevisionsCollectionConfiguration configuration,
            long revisionsCount,
            bool stopWhenReachingAge,
            DeleteOldRevisionsResult result)
        {
            result.HasMore = false;
            var deleted = 0L;

            long numberOfRevisionsToDelete;
            var hasMaxUponUpdate = false;

            if (configuration.MinimumRevisionsToKeep.HasValue == false
                && configuration.MinimumRevisionAgeToKeep.HasValue == false) // doc isn't deleted and there's no limmit in the config except PurgeOnDelete
            {
                yield break;
            }

            if
                (configuration.MinimumRevisionsToKeep.HasValue) // obey the configuration.MinimumRevisionsToKeep (and the configuration.MaximumRevisionsToDeleteUponDocumentUpdate)
            {
                numberOfRevisionsToDelete = revisionsCount - configuration.MinimumRevisionsToKeep.Value;
                if (numberOfRevisionsToDelete > 0 && configuration.MaximumRevisionsToDeleteUponDocumentUpdate.HasValue &&
                    configuration.MaximumRevisionsToDeleteUponDocumentUpdate.Value < numberOfRevisionsToDelete)
                {
                    numberOfRevisionsToDelete = configuration.MaximumRevisionsToDeleteUponDocumentUpdate.Value;
                    hasMaxUponUpdate = true;
                }

                if (numberOfRevisionsToDelete <= 0)
                    yield break;
            }
            else //  obey the configuration.MinimumRevisionAgeToKeep
            {
                hasMaxUponUpdate = configuration.MaximumRevisionsToDeleteUponDocumentUpdate.HasValue;
                // delete all revisions which age has passed
                numberOfRevisionsToDelete = configuration.MaximumRevisionsToDeleteUponDocumentUpdate ?? long.MaxValue;
            }

            while (true)
            {
                var ended = true;
                foreach (var read in table.SeekForwardFrom(RevisionsSchema.Indexes[IdAndEtagSlice], prefixSlice, result.Skip, startsWith: true))
                {
                    if (numberOfRevisionsToDelete <= deleted)
                        break;

                    var tvr = read.Result.Reader;
                    var revision = TableValueToRevision(context, ref tvr, DocumentFields.ChangeVector | DocumentFields.LowerId);

                    if (configuration.MinimumRevisionAgeToKeep.HasValue &&
                        _database.Time.GetUtcNow() - revision.LastModified <= configuration.MinimumRevisionAgeToKeep.Value)
                    {
                        revision.Dispose();

                        if (stopWhenReachingAge == false)
                        {
                            result.Skip++;
                            ended = false;
                        }

                        break;
                    }

                    yield return revision;

                    deleted++;

                    ended = false;
                    break;
                }

                if (ended)
                    break;
            }

            Debug.Assert(numberOfRevisionsToDelete >= deleted);
            result.HasMore = hasMaxUponUpdate && deleted == numberOfRevisionsToDelete; // we use maxUponUpdate and we are not in the last delete
                                                                                       // (in the last delete we probably deletes the initialRevisionsCount%maxUponUpdate, which is probably less then maxUponUpdate).
        }

        private long DeleteRevisionsInternal(DocumentsOperationContext context, Table table, Slice lowerIdPrefix, CollectionName collectionName,
            ChangeVector changeVector, long lastModifiedTicks,
            IEnumerable<Document> revisionsToRemove,
            DeleteOldRevisionsResult result,
            DocumentFlags tombstoneFlags)
        {
            var writeTables = new Dictionary<string, Table>();
            long maxEtagDeleted = 0;
            var deleted = 0L;

            var first = true;
            Document lastRevisionToDelete = null;

            foreach (var revision in revisionsToRemove)
            {
                if (first)
                {
                    lastRevisionToDelete = revision;
                    first = false;
                    result.Skip++;
                    continue;
                }

                maxEtagDeleted = Math.Max(maxEtagDeleted, lastRevisionToDelete.Etag);
                DeleteRevisionFromTable(context, table, writeTables, lastRevisionToDelete, collectionName, changeVector, lastModifiedTicks, tombstoneFlags);

                deleted++;
                UpdateRevisionCountsByOne(context, lastRevisionToDelete.Flags, lowerIdPrefix, table, lastRevisionToDelete.Etag, increment: false);
                lastRevisionToDelete = revision;
            }

            // If the last revision you got to remove is the last (newest) revision of the document and it is 'Delete Revision',
            // and the doc still has revisions in addition to it,
            // then don't delete it, so the previous revisions that remained wont become orphan.
            if (lastRevisionToDelete != null)
            {
                var remained = result.PreviousCount - deleted;
                var skipLast = lastRevisionToDelete.Flags.Contain(DocumentFlags.DeleteRevision) && remained > 1 &&
                               RevisionIsLast(context, table, lowerIdPrefix, lastRevisionToDelete.Etag);

                if (skipLast == false)
                {
                    maxEtagDeleted = Math.Max(maxEtagDeleted, lastRevisionToDelete.Etag);
                    DeleteRevisionFromTable(context, table, writeTables, lastRevisionToDelete, collectionName, changeVector, lastModifiedTicks, tombstoneFlags);
                    deleted++;
                    UpdateRevisionCountsByOne(context, lastRevisionToDelete.Flags, lowerIdPrefix, table, lastRevisionToDelete.Etag, increment: false);
                }
            }

            _database.DocumentsStorage.EnsureLastEtagIsPersisted(context, maxEtagDeleted);
            return deleted;
        }

        private bool RevisionIsLast(DocumentsOperationContext context, Table table, Slice lowerIdPrefix, long etag)
        {
            var lowerId = new Slice(context.Allocator.Slice(lowerIdPrefix.Content, 0, lowerIdPrefix.Size - 1)); // cut the prefix seperator from the end of the slice
            using (GetKeyWithEtag(context, lowerId, etag, out var compoundPrefix))
            {
                foreach (var read in table.SeekForwardFromPrefix(RevisionsSchema.Indexes[IdAndEtagSlice], start: compoundPrefix, prefix: lowerIdPrefix, skip: 1))
                {
                    return false;
                }
            }

            return true;
        }


        private bool ShouldAdoptRevision(DocumentsOperationContext context, Slice lowerId, Slice lowerIdPrefix, CollectionName collectionName, out Table table, out Document lastRevision)
        {
            lastRevision = null;
            table = null;

            var local = _documentsStorage.Get(context, lowerId, fields: DocumentFields.Default, throwOnConflict: false);
            if (local != null) // doc isn't deleted, so we don't need to create delete revision
                return false;

            lastRevision = GetLastRevisionFor(context, lowerId, lowerIdPrefix, collectionName, out table);
            return lastRevision != null && lastRevision.Flags.Contain(DocumentFlags.DeleteRevision) == false;
        }

        private Document GetLastRevisionFor(DocumentsOperationContext context,
            Slice lowerId,
            Slice lowerIdPrefix,
            CollectionName collectionName,
            out Table table)
        {
            table = null;

            using (GetKeyWithEtag(context, lowerId, etag: long.MaxValue, out var compoundPrefix))
            {
                table = EnsureRevisionTableCreated(context.Transaction.InnerTransaction, collectionName);
                var holder = table.SeekOneBackwardFrom(RevisionsSchema.Indexes[IdAndEtagSlice], lowerIdPrefix, compoundPrefix);
                if (holder == null)
                {
                    table = null;
                    return null;
                }

                return TableValueToRevision(context, ref holder.Reader, DocumentFields.ChangeVector);
            }
        }

        internal void DeleteRevisionFromTable(DocumentsOperationContext context, Table table, Dictionary<string, Table> writeTables,
            Document revision, CollectionName collectionName,
            ChangeVector changeVector, long lastModifiedTicks, DocumentFlags flags)
        {
            using (BuildRevisionKeys(context, context.GetChangeVector(revision.ChangeVector), revision.LowerId,
                                              out RevisionKeys keys))
            {
                CreateTombstone(context, in keys.Tombstone, revision.Etag, collectionName, changeVector, lastModifiedTicks, flags);

                if (revision.Flags.Contain(DocumentFlags.HasAttachments))
                {
                    _documentsStorage.AttachmentsStorage.DeleteRevisionAttachments(context, in keys, changeVector, lastModifiedTicks, flags);
                }

                Table writeTable = null;
                if (TryReadRevision(table, in keys.Revision, out var tvr) && table.IsOwned(tvr.Id))
                {
                    writeTable = table;
                }
                else
                {
                    // We request to delete revision with the wrong collection
                    var revisionData = TableValueToRevision(context, ref tvr, DocumentFields.Data).Data;

                    var collection = _documentsStorage.ExtractCollectionName(context, revisionData);
                    if (writeTables.TryGetValue(collection.Name, out writeTable) == false)
                    {
                        writeTable = EnsureRevisionTableCreated(context.Transaction.InnerTransaction, collection);
                        writeTables[collection.Name] = writeTable;
                    }
                }
                DeleteRevisionByKey(writeTable, in keys.Revision);
            }

            revision.Dispose();
        }

        public static bool ShouldSkipForceCreated(bool skipForceCreated, DocumentFlags revisionFlags)
        {
            return skipForceCreated && revisionFlags.Contain(DocumentFlags.ForceCreated);
        }

        private class ConflictedRevisionsDeletionState
        {
            private readonly RevisionsCollectionConfiguration _config; // conflict revisions config
            private readonly long _conflictCount; // conflict revisions count before the delete
            private readonly long _regularCount;  // not-conflict revisions count before the delete

            private long _regularDeletedCount = 0; // count of not-conflict deleted revisions
            private long _conflictDeletedCount = 0; // count of conflict deleted revisions
            private long _skippedForceCreated = 0;
            public long DeletedCount => _regularDeletedCount + _conflictDeletedCount;
            public bool FinishedRegular { get; private set; }
            public bool FinishedConflicted { get; private set; }

            private readonly bool _skipForceCreated;
            private readonly DateTime _databaseTime;
            private readonly long? _minimumConflictRevisionsToKeep;

            public ConflictedRevisionsDeletionState(long allRevisionCount, long conflictRevisionsCount,
                RevisionsCollectionConfiguration conflictConfig, HandleConflictRevisionsFlags handlingFlags,
                DateTime databaseTime, bool documentDeleted)
            {
                ValidateFlags(handlingFlags);

                _config = conflictConfig;
                _conflictCount = conflictRevisionsCount;
                _regularCount = allRevisionCount - conflictRevisionsCount;

                _databaseTime = databaseTime;
                _skipForceCreated = handlingFlags.HasFlag(HandleConflictRevisionsFlags.ForceCreated) == false;

                FinishedRegular = handlingFlags.HasFlag(HandleConflictRevisionsFlags.Regular) == false || AllRegularAreDeleted();

                if (documentDeleted && _config.PurgeOnDelete)
                {
                    _minimumConflictRevisionsToKeep = 0L;
                    FinishedConflicted = ConflictedReachedMinimumToKeep();
                }
                else if (_config.MinimumRevisionsToKeep.HasValue == false && _config.MinimumRevisionAgeToKeep.HasValue == false)
                {
                    FinishedConflicted = true;
                }
                else
                {
                    _minimumConflictRevisionsToKeep = _config.MinimumRevisionsToKeep;
                    FinishedConflicted = ConflictedReachedMinimumToKeep();
                }
            }

            void ValidateFlags(HandleConflictRevisionsFlags flags)
            {
                if (flags == HandleConflictRevisionsFlags.None)
                {
                    throw new InvalidOperationException($"Cannot delete conflict revisions without deleting.");
                }
                if (flags.HasFlag(HandleConflictRevisionsFlags.Conflicted) == false)
                {
                    throw new InvalidOperationException($"Cannot delete conflict revisions without deleting conflict revisions.");
                }
                if (flags.HasFlag(HandleConflictRevisionsFlags.Regular) == false && flags.HasFlag(HandleConflictRevisionsFlags.ForceCreated))
                {
                    throw new InvalidOperationException($"Cannot delete force-created revisions without deleting also regular revisions.");
                }
            }

            public bool ReachedMaximumRevisionsToDeleteUponDocumentUpdate() =>
                    _config.MaximumRevisionsToDeleteUponDocumentUpdate.HasValue &&
                        _config.MaximumRevisionsToDeleteUponDocumentUpdate.Value <= DeletedCount;

            public bool ShouldDelete(Document revision)
            {
                if (revision.Flags.Contain(DocumentFlags.Conflicted) || revision.Flags.Contain(DocumentFlags.Resolved))
                {
                    if (ShouldDeleteConflicted(revision.LastModified, revision.Flags) == false)
                    {
                        return false;
                    }
                }
                else
                {
                    if (ShouldDeleteNonConflicted(revision.Flags) == false)
                    {
                        return false;
                    }
                }

                return true;
            }

            private bool ShouldDeleteConflicted(DateTime revisionLastModified, DocumentFlags revisionFlags)
            {

                if (FinishedConflicted)
                    return false;

                if (ConflictedReachedAge(revisionLastModified))
                {
                    FinishedConflicted = true;
                    return false;
                }

                _conflictDeletedCount++;
                FinishedConflicted |= ConflictedReachedMinimumToKeep();
                return true;
            }

            private bool ShouldDeleteNonConflicted(DocumentFlags revisionFlags)
            {
                if (FinishedRegular)
                {
                    return false;
                }

                if (ShouldSkipForceCreated(_skipForceCreated, revisionFlags))
                {
                    _skippedForceCreated++;
                    FinishedRegular |= AllRegularAreDeleted();
                    return false;
                }

                _regularDeletedCount++;
                FinishedRegular |= AllRegularAreDeleted();
                return true;
            }

            private bool AllRegularAreDeleted() => _regularCount - (_regularDeletedCount + _skippedForceCreated) == 0;

            private bool ConflictedReachedMinimumToKeep() => _minimumConflictRevisionsToKeep.HasValue && _conflictCount - _conflictDeletedCount <= _minimumConflictRevisionsToKeep.Value;

            private bool ConflictedReachedAge(DateTime revLastModify)
            {
                if (_config.MinimumRevisionAgeToKeep.HasValue)
                {
                    var diff = _databaseTime - revLastModify;
                    if (diff <= _config.MinimumRevisionAgeToKeep.Value) // reached not out of date
                    {
                        return true;
                    }
                }
                return false;
            }
        }

        [Flags]
        private enum HandleConflictRevisionsFlags
        {
            None = 0,
            Conflicted = 1,
            Regular = 1 << 1,
            ForceCreated = 1 << 2
        }


        private IEnumerable<Document> GetRevisionsForConflict(
            DocumentsOperationContext context, Table table, Slice prefixSlice,
            NonPersistentDocumentFlags nonPersistentFlags, bool skipForceCreated, long revisionCount, bool documentDeleted,
            DeleteOldRevisionsResult result)
        {
            var handlingFlags = HandleConflictRevisionsFlags.Conflicted;
            if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.ByEnforceRevisionConfiguration))
            {
                handlingFlags |= HandleConflictRevisionsFlags.Regular;
                if (skipForceCreated == false)
                    handlingFlags |= HandleConflictRevisionsFlags.ForceCreated;
            }

            var databaseTime = _database.Time.GetUtcNow();


            var conflictRevisionsCount = GetConflictRevisionsCount(context, table, prefixSlice);

            var state = new ConflictedRevisionsDeletionState(revisionCount, conflictRevisionsCount, ConflictConfiguration.Default,
                handlingFlags, databaseTime, documentDeleted);

            result.HasMore = false;

            if (handlingFlags.HasFlag(HandleConflictRevisionsFlags.Regular))
                return GetRevisionsToDeleteByIdAndEtag(context, table, prefixSlice, state, result);

            return GetConflictRevisionsToDelete(context, prefixSlice, state, result);
        }

        // Regular revisions are candidates here too, so every revision of the document has to be examined.
        private IEnumerable<Document> GetRevisionsToDeleteByIdAndEtag(DocumentsOperationContext context, Table table, Slice prefixSlice,
            ConflictedRevisionsDeletionState state, DeleteOldRevisionsResult result)
        {
            while (true)
            {
                var ended = true;
                foreach (var read in table.SeekForwardFrom(RevisionsSchema.Indexes[IdAndEtagSlice], prefixSlice, result.Skip, startsWith: true))
                {
                    if (state.ReachedMaximumRevisionsToDeleteUponDocumentUpdate())
                    {
                        result.HasMore = true;
                        yield break;
                    }

                    if (state.FinishedRegular && state.FinishedConflicted)
                    {
                        yield break;
                    }

                    var tvr = read.Result.Reader;
                    var revision = TableValueToRevision(context, ref tvr, DocumentFields.ChangeVector | DocumentFields.LowerId);

                    if (state.ShouldDelete(revision) == false)
                    {
                        revision.Dispose();
                        result.Skip++;
                        continue;
                    }

                    yield return revision;
                    ended = false;
                    break;
                }

                if (ended)
                {
                    yield break;
                }
            }
        }

        // Seeking IdAndEtag would decompress every regular revision passed over, into tx-lifetime buffers.
        private IEnumerable<Document> GetConflictRevisionsToDelete(DocumentsOperationContext context, Slice prefixSlice,
            ConflictedRevisionsDeletionState state, DeleteOldRevisionsResult result)
        {
            // the etags are listed under the document's key, but the index they are looked up in is global,
            // so a revision whose collection has changed is reached here as well
            var allRevisionsTable = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
            var etagsIndex = RevisionsSchema.FixedSizeIndexes[AllRevisionsEtagsSlice];
            var tree = context.Transaction.InnerTransaction.ReadTree(ConflictRevisionsSlice);

            while (true)
            {
                var ended = true;

                using (var it = tree.MultiRead(prefixSlice))
                {
                    if (it.Seek(Slices.BeforeAllKeys) == false)
                        yield break;

                    if (it.Skip(result.Skip) == false)
                        yield break;

                    do
                    {
                        if (state.ReachedMaximumRevisionsToDeleteUponDocumentUpdate())
                        {
                            result.HasMore = true;
                            yield break;
                        }

                        if (state.FinishedConflicted)
                            yield break;

                        var etag = it.CurrentKey.CreateReader().ReadBigEndianInt64();
                        if (etag == ListedMarkerEtag) // the marker sorts last, so no revision follows it
                            yield break;

                        if (allRevisionsTable.FindByIndex(etagsIndex, etag, out var tvr) == false)
                        {
                            result.Skip++;
                            continue;
                        }

                        var revision = TableValueToRevision(context, ref tvr, DocumentFields.ChangeVector | DocumentFields.LowerId);

                        if (state.ShouldDelete(revision) == false)
                        {
                            revision.Dispose();
                            result.Skip++;
                            continue;
                        }

                        yield return revision;
                        ended = false;
                        break;
                    } while (it.MoveNext());
                }

                if (ended)
                {
                    yield break;
                }
            }
        }

        private long GetConflictRevisionsCount(DocumentsOperationContext context, Table table, Slice prefixSlice)
        {
            return ListConflictRevisionsOnce(context, table, prefixSlice) - 1;
        }

        public enum RevisionType
        {
            All,
            Regular,
            Deleted
        }

        public IEnumerable<Document> GetRevisionsInReverseEtagOrder(DocumentsOperationContext context, RevisionType type, int skip, int take)
        {
            if (take == 0)
                yield break;

            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);


            IEnumerable<TableValueHolder> revisions;

            using var _ = GetEtagAsSlice(context, 0, out var startSlice);

            switch (type)
            {
                case RevisionType.All:
                    revisions = table.SeekBackwardFromLast(RevisionsSchema.FixedSizeIndexes[AllRevisionsEtagsSlice], skip);
                    break;
                case RevisionType.Regular:
                    revisions = EnumerateSeekResults(table.SeekBackwardFrom(RevisionsSchema.Indexes[DeleteRevisionEtagSlice], prefix: null, last: startSlice, skip));
                    break;
                case RevisionType.Deleted:
                    revisions = EnumerateSeekResults(table.SeekBackwardFrom(RevisionsSchema.Indexes[DeleteRevisionEtagSlice], prefix: null, last: Slices.AfterAllKeys, skip));
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(type), $"Unsupported revision type: {type}");
            }

            TableValueHolder prevTvh = null;
            foreach (var tvh in revisions)
            {
                if (prevTvh != null)
                    context.Transaction.InnerTransaction.ForgetAbout(prevTvh.Reader.Id);

                prevTvh = tvh;

                if (type == RevisionType.Deleted)
                {
                    var etag = TableValueToEtag((int)RevisionsTable.DeletedEtag, ref tvh.Reader);
                    if (etag == NotDeletedRevisionMarker)
                        yield break;
                }

                yield return TableValueToRevision(context, ref tvh.Reader, DocumentFields.Id | DocumentFields.ChangeVector | DocumentFields.Data);
                if (--take <= 0)
                    yield break;
            }

            yield break;

            static IEnumerable<TableValueHolder> EnumerateSeekResults(IEnumerable<SeekResult> enumerable)
            {
                foreach (var seekResult in enumerable)
                    yield return seekResult.Result;
            }
        }

        public IEnumerable<Document> GetRevisionsInReverseEtagOrderForCollection(DocumentsOperationContext context, RevisionType type, string collection, int skip, int take)
        {
            var collectionName = new CollectionName(collection);
            var tableName = collectionName.GetTableName(CollectionTableType.Revisions);
            var table = context.Transaction.InnerTransaction.OpenTable(RevisionsSchema, tableName);
            if (table == null || take == 0)
                yield break;

            TableValueHolder prevTvh = null;
            foreach (var tvh in table.SeekBackwardFromLast(RevisionsSchema.FixedSizeIndexes[CollectionRevisionsEtagsSlice], skip))
            {
                if (prevTvh != null)
                    context.Transaction.InnerTransaction.ForgetAbout(prevTvh.Reader.Id);

                prevTvh = tvh;

                var tvr = tvh.Reader;
                var revision = TableValueToRevision(context, ref tvr, DocumentFields.Id | DocumentFields.ChangeVector);

                switch (type)
                {
                    case RevisionType.All:
                        break;
                    case RevisionType.Regular:
                        if (revision.Flags.Contain(DocumentFlags.DeleteRevision))
                            continue;
                        break;
                    case RevisionType.Deleted:
                        if (revision.Flags.Contain(DocumentFlags.DeleteRevision) == false)
                            continue;
                        break;
                    default:
                        throw new ArgumentOutOfRangeException(nameof(type), $"Unsupported revision type: {type}");

                }

                yield return revision;
                take--;
                if (take <= 0)
                    yield break;
            }
        }

        public IEnumerable<string> GetRevisionsIdsByPrefix(DocumentsOperationContext context, string prefix, int pageSize)
        {
            if (pageSize <= 0)
                yield break;

            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
            using (DocumentIdWorker.GetLoweredIdSliceFromId(context, prefix, out var lowerPrefix))
            {
                string startId = prefix;
                var hasMoreIds = true;
                var first = true;

                while (hasMoreIds && pageSize > 0)
                {
                    hasMoreIds = false;
                    using (DocumentIdWorker.GetLoweredIdSliceFromId(context, startId, out var idSlice))
                    using (GetKeyWithEtag(context, idSlice, long.MaxValue, out var compoundPrefix))
                    {
                        var startSlice = first ? idSlice : compoundPrefix;
                        first = false;

                        foreach (var item in table.SeekForwardFromPrefix(RevisionsSchema.Indexes[IdAndEtagSlice], startSlice, lowerPrefix, skip: 0))
                        {
                            var revision = TableValueToRevision(context, ref item.Result.Reader, DocumentFields.LowerId | DocumentFields.Id);
                            startId = revision.LowerId;
                            yield return revision.Id;

                            hasMoreIds = true;
                            pageSize--;
                            break;
                        }
                    }
                }
            }
        }

        private IEnumerable<Document> GetAllRevisions(DocumentsOperationContext context, Table table, Slice prefixSlice,
            long? maxDeletesUponUpdate,
            Func<Document, bool> shouldSkip,
            DeleteOldRevisionsResult result)
        {
            var deleted = 0L;

            while (true)
            {
                var ended = true;

                foreach (var read in table.SeekForwardFrom(RevisionsSchema.Indexes[IdAndEtagSlice], prefixSlice, result.Skip, startsWith: true))
                {
                    if (maxDeletesUponUpdate.HasValue && deleted >= maxDeletesUponUpdate.Value)
                    {
                        result.HasMore = true;
                        yield break;
                    }

                    var tvr = read.Result.Reader;
                    var revision = TableValueToRevision(context, ref tvr, DocumentFields.ChangeVector | DocumentFields.LowerId);

                    if (shouldSkip != null && shouldSkip.Invoke(revision))
                    {
                        revision.Dispose();
                        result.Skip++;
                        continue;
                    }

                    yield return revision;

                    deleted++;

                    ended = false;
                    break;
                }

                if (ended)
                    break;
            }
        }

        public string GetLastRevisionChangeVector(DocumentsOperationContext context)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
            var tvr = table.ReadLast(RevisionsSchema.FixedSizeIndexes[AllRevisionsEtagsSlice]);
            if (tvr == null)
                return null;

            return ReadChangeVectorFromTvr(context, ref tvr.Reader);
        }

        public string GetLastRevisionChangeVectorForCollection(DocumentsOperationContext context, string collection)
        {
            var table = GetExistingTable(context.Transaction.InnerTransaction, new CollectionName(collection));
            if (table == null)
                return null;
            var tvr = table.ReadLast(RevisionsSchema.FixedSizeIndexes[CollectionRevisionsEtagsSlice]);
            if (tvr == null)
                return null;
            return ReadChangeVectorFromTvr(context, ref tvr.Reader);
        }

        public void DeleteRevision(DocumentsOperationContext context, string documentId, string collection, string changeVector, long lastModifiedTicks, DocumentFlags flags = DocumentFlags.None)
        {
            var collectionName = _documentsStorage.ExtractCollectionName(context, collection);
            var table = EnsureRevisionTableCreated(context.Transaction.InnerTransaction, collectionName);

            long revisionEtag;

            using (BuildRevisionKeys(context, context.GetChangeVector(changeVector), documentId,
                                              out RevisionKeys keys))
            {
                if (TryReadRevision(table, in keys.Revision, out TableValueReader tvr))
                {
                    EnsureValidRevisionTable(context, in keys.Revision, ref table, ref tvr);

                    using (TableValueToSlice(context, (int)RevisionsTable.LowerId, ref tvr, out Slice lowerId))
                    using (GetKeyPrefix(context, lowerId, out Slice prefixSlice))
                    {
                        var deletedFlags = TableValueToFlags((int)RevisionsTable.Flags, ref tvr);
                        var deletedRevisionEtag = TableValueToEtag((int)RevisionsTable.Etag, ref tvr);
                        UpdateRevisionCountsByOne(context, deletedFlags, prefixSlice, table, deletedRevisionEtag, increment: false);
                    }

                    revisionEtag = TableValueToEtag((int)RevisionsTable.Etag, ref tvr);

                    table.Delete(tvr.Id);
                }
                else
                {
                    var tombstoneTable = context.Transaction.InnerTransaction.OpenTable(_documentsStorage.TombstonesSchema, RevisionsTombstonesSlice);
                    if (VerifyRevisionTombstoneExists(tombstoneTable, in keys.Tombstone))
                        return;

                    // we need to generate a unique etag if we got a tombstone revisions from replication,
                    // but we don't want to mess up the order of events so the delete revision etag we use is negative
                    revisionEtag = _documentsStorage.GenerateNextEtagForReplicatedTombstoneMissingDocument(context);
                }

                CreateTombstone(context, in keys.Tombstone, revisionEtag, collectionName, changeVector, lastModifiedTicks, flags);
            }
        }

        private unsafe void CreateTombstone(DocumentsOperationContext context, in RevisionTombstoneKey tombstoneKey, long revisionEtag,
            CollectionName collectionName, string tombstoneChangeVector, long lastModifiedTicks, DocumentFlags flags = DocumentFlags.None)
        {
            var table = context.Transaction.InnerTransaction.OpenTable(_documentsStorage.TombstonesSchema, RevisionsTombstonesSlice);
            if (VerifyRevisionTombstoneExists(table, in tombstoneKey))
                return; // revisions (and revisions tombstones) are immutable, we can safely ignore this

            var newEtag = _documentsStorage.GenerateNextEtag();

            using (DocumentIdWorker.GetStringPreserveCase(context, collectionName.Name, out Slice collectionSlice))
            using (Slice.From(context.Allocator, tombstoneChangeVector, out Slice cv))
            using (table.Allocate(out TableValueBuilder tvb))
            {
                tvb.Add(tombstoneKey.HashComposite.Content.Ptr, tombstoneKey.HashComposite.Size);
                tvb.Add(Bits.SwapBytes(newEtag));
                tvb.Add(Bits.SwapBytes(revisionEtag));
                tvb.Add(context.GetTransactionMarker());
                tvb.Add((byte)Tombstone.TombstoneType.Revision);
                tvb.Add(collectionSlice);
                tvb.Add((int)flags);
                tvb.Add(cv.Content.Ptr, cv.Size);
                tvb.Add(lastModifiedTicks);
                tvb.Add(tombstoneKey.RevisionVersion.Content.Ptr, tombstoneKey.RevisionVersion.Size);   // 9 TombstoneTable.RevisionVersion
                DeleteRevisionTombstoneByKey(table, in tombstoneKey);
                table.Set(tvb);
            }
        }

        internal static long IncrementCountOfRevisions(DocumentsOperationContext context, Slice prefixedLowerId, long delta)
        {
            var numbers = context.Transaction.InnerTransaction.ReadTree(RevisionsCountSlice);
            return numbers.Increment(prefixedLowerId, delta);
        }

        private void UpdateRevisionCountsByOne(DocumentsOperationContext context, DocumentFlags flags, Slice lowerIdPrefix, Table table, long etag, bool increment = true)
        {
            var count = IncrementCountOfRevisions(context, lowerIdPrefix, increment ? 1 : -1);

            if (flags.Contain(DocumentFlags.Conflicted) || flags.Contain(DocumentFlags.Resolved))
            {
                if (increment)
                    AddConflictRevision(context, table, lowerIdPrefix, etag);
                else
                    RemoveConflictRevision(context, lowerIdPrefix, etag);
            }

            if (increment == false && count == 0)
                RemoveConflictRevisionsListing(context, lowerIdPrefix);
        }

        private void AddConflictRevision(DocumentsOperationContext context, Table table, Slice prefixedLowerId, long etag)
        {
            ListConflictRevisionsOnce(context, table, prefixedLowerId);

            using (DocumentsStorage.GetEtagAsSlice(context, etag, out var etagSlice))
                context.Transaction.InnerTransaction.ReadTree(ConflictRevisionsSlice).MultiAdd(prefixedLowerId, etagSlice);
        }

        private void RemoveConflictRevision(DocumentsOperationContext context, Slice prefixedLowerId, long etag)
        {
            using (DocumentsStorage.GetEtagAsSlice(context, etag, out var etagSlice))
                context.Transaction.InnerTransaction.ReadTree(ConflictRevisionsSlice).MultiDelete(prefixedLowerId, etagSlice);
        }

        private void RemoveConflictRevisionsListing(DocumentsOperationContext context, Slice prefixedLowerId)
        {
            var tree = context.Transaction.InnerTransaction.ReadTree(ConflictRevisionsSlice);
            var markerIsTheOnlyValue = tree.MultiCount(prefixedLowerId) == 1;
            if (markerIsTheOnlyValue == false)
                return;

            RemoveConflictRevision(context, prefixedLowerId, ListedMarkerEtag);
        }

        // Etags start at 1; this marker makes a listed document's key exist even when it has no conflict revisions.
        private const long ListedMarkerEtag = -1;

        // Returns the number of values under the key, the marker included.
        private long ListConflictRevisionsOnce(DocumentsOperationContext context, Table table, Slice prefixedLowerId)
        {
            var tree = context.Transaction.InnerTransaction.ReadTree(ConflictRevisionsSlice);

            var count = tree.MultiCount(prefixedLowerId);
            if (count > 0)
                return count;

            using (DocumentsStorage.GetEtagAsSlice(context, ListedMarkerEtag, out var markerSlice))
                tree.MultiAdd(prefixedLowerId, markerSlice);
            count = 1;

            foreach (var read in table.SeekForwardFrom(RevisionsSchema.Indexes[IdAndEtagSlice], prefixedLowerId, skip: 0, startsWith: true))
            {
                var tvr = read.Result.Reader;
                using (var revision = TableValueToRevision(context, ref tvr, DocumentFields.Default))
                {
                    if (revision.Flags.Contain(DocumentFlags.Conflicted) == false && revision.Flags.Contain(DocumentFlags.Resolved) == false)
                        continue;

                    using (DocumentsStorage.GetEtagAsSlice(context, revision.Etag, out var etagSlice))
                        tree.MultiAdd(prefixedLowerId, etagSlice);
                    count++;
                }
            }

            return count;
        }

        public void Delete(DocumentsOperationContext context, string id, Slice lowerId, CollectionName collectionName, ChangeVector changeVector,
            long lastModifiedTicks, NonPersistentDocumentFlags nonPersistentFlags, DocumentFlags flags)
        {
            var deleteRevisionDocument = context.ReadObject(new DynamicJsonValue
            {
                [Constants.Documents.Metadata.Key] = new DynamicJsonValue
                {
                    [Constants.Documents.Metadata.Collection] = collectionName.Name
                }
            }, "RevisionsBin");
            Delete(context, lowerId, id, collectionName, deleteRevisionDocument, changeVector, lastModifiedTicks, nonPersistentFlags, flags);
        }

        public void Delete(DocumentsOperationContext context, string id, CollectionName collectionName,
            DocumentFlags flags, NonPersistentDocumentFlags nonPersistentFlags, ChangeVector changeVector, long lastModifiedTicks)
        {
            using (DocumentIdWorker.Compatibility.GetLowerIdSliceAndStorageKey(context, id, out Slice lowerId, out Slice idPtr))
            {
                Delete(context, id, lowerId, collectionName, changeVector, lastModifiedTicks, nonPersistentFlags, flags);
            }
        }

        private unsafe void Delete(DocumentsOperationContext context, Slice lowerId, string id, CollectionName collectionName,
            BlittableJsonReaderObject deleteRevisionDocument, ChangeVector changeVector,
            long lastModifiedTicks, NonPersistentDocumentFlags nonPersistentFlags, DocumentFlags flags)
        {
            if (nonPersistentFlags.Contain(NonPersistentDocumentFlags.SkipRevisionCreation))
                return;

            Debug.Assert(changeVector != null, "Change vector must be set");
            var hadRevisions = flags.Contain(DocumentFlags.HasRevisions);
            flags = flags.Strip(DocumentFlags.HasAttachments);
            flags |= DocumentFlags.HasRevisions;

            var fromReplication = nonPersistentFlags.Contain(NonPersistentDocumentFlags.FromReplication);
            var fromResharding = nonPersistentFlags.Contain(NonPersistentDocumentFlags.FromResharding);

            var configuration = GetRevisionsConfiguration(collectionName.Name, flags);
            if (configuration.Disabled && hadRevisions == false && fromReplication == false)
                return;

            var table = EnsureRevisionTableCreated(context.Transaction.InnerTransaction, collectionName);

            using (BuildRevisionKeys(context, changeVector, id, out RevisionKeys keys))
            {
                if (IsExistingNewerTombstone(context, in keys.Tombstone, flags, nonPersistentFlags, lastModifiedTicks))
                    return;

                var revisionExists = TryReadRevision(table, in keys.Revision, out var tvr);
                if (revisionExists)
                {
                    MarkRevisionsAsConflictedIfNeeded(context, in keys, flags, tvr, table, changeVector);
                    return;
                }

                using var _ = GetKeyPrefix(context, lowerId, out Slice lowerIdPrefix);

                if (configuration.PurgeOnDelete && (fromResharding || fromReplication == false))
                {
                    DeleteOldRevisions(context, table, lowerIdPrefix, collectionName, configuration,
                        NonPersistentDocumentFlags.None,
                        changeVector, lastModifiedTicks, documentDeleted: true, skipForceCreated: false, flags);
                    return;
                }

                PutFromRevisionIfChangeVectorIsGreater(context, null, id, changeVector, lastModifiedTicks, flags, nonPersistentFlags, collectionName);

                var newEtag = _database.DocumentsStorage.GenerateNextEtag();
                var newEtagSwapBytes = Bits.SwapBytes(newEtag);

                WriteRevisionTableRecord(context, table, in keys, new RevisionsTableRow
                {
                    EtagSwapBytes = newEtagSwapBytes,
                    DocumentPtr = deleteRevisionDocument.BasePointer,
                    DocumentSize = deleteRevisionDocument.Size,
                    Flags = DocumentFlags.DeleteRevision | flags,
                    DeletedEtagOrMarker = newEtagSwapBytes,
                    LastModifiedTicks = lastModifiedTicks,
                    TransactionMarker = context.GetTransactionMarker(),
                    ResolvedField = flags.Contain(DocumentFlags.Resolved) ? (int)DocumentFlags.Resolved : 0,
                    FullChangeVector = changeVector
                }, isInsert: true);

                UpdateRevisionCountsByOne(context, flags, lowerIdPrefix, table, newEtag);
                DeleteOldRevisions(context, table, lowerIdPrefix, collectionName, configuration, nonPersistentFlags, changeVector, lastModifiedTicks,
                    documentDeleted: true, skipForceCreated: false);
            }
        }

        private void MarkRevisionsAsConflictedIfNeeded(DocumentsOperationContext context, in RevisionKeys keys, DocumentFlags flags, TableValueReader tvr, Table table,
            ChangeVector incomingChangeVector)
        {
            // Revisions are immutable, but if there was a conflict we need to update the flags accordingly with the `Conflicted` flag.
            if (flags.Contain(DocumentFlags.Conflicted))
            {
                var currentFlags = TableValueToFlags((int)RevisionsTable.Flags, ref tvr);
                if (currentFlags.Contain(DocumentFlags.Conflicted) == false)
                {
                    MarkRevisionAsConflicted(context, tvr, table, in keys, incomingChangeVector);
                }
            }
        }

        private unsafe void MarkRevisionAsConflicted(DocumentsOperationContext context, TableValueReader tvr, Table table, in RevisionKeys keys, ChangeVector incomingChangeVector)
        {
            EnsureValidRevisionTable(context, in keys.Revision, ref table, ref tvr);

            var revisionCopy = context.GetMemory(tvr.Size);
            // we have to copy it to the side because we might do a defrag during update, and that
            // can cause corruption if we read from the old value (which we just deleted)
            Memory.Copy(revisionCopy.Address, tvr.Pointer, tvr.Size);
            var copyTvr = new TableValueReader(revisionCopy.Address, tvr.Size);

            var revision = TableValueToRevision(context, ref copyTvr);
            var flags = revision.Flags | DocumentFlags.Conflicted;
            var newEtag = _database.DocumentsStorage.GenerateNextEtag();
            var deletedEtag = TableValueToEtag((int)RevisionsTable.DeletedEtag, ref tvr);
            var resolvedFlag = TableValueToFlags((int)RevisionsTable.Resolved, ref tvr);

            WriteRevisionTableRecord(context, table, in keys, new RevisionsTableRow
            {
                EtagSwapBytes = Bits.SwapBytes(newEtag),
                DocumentPtr = revision.Data.BasePointer,
                DocumentSize = revision.Data.Size,
                Flags = flags,
                DeletedEtagOrMarker = Bits.SwapBytes(deletedEtag),
                LastModifiedTicks = revision.LastModified.Ticks,
                TransactionMarker = context.GetTransactionMarker(),
                ResolvedField = (int)resolvedFlag,
                // Use incoming full CV: a Legacy source's `revision.ChangeVector` is version-only (field 0), would violate rule B.
                FullChangeVector = incomingChangeVector
            }, isInsert: false);

            using (GetKeyPrefix(context, keys.Slices.LowerId, out var lowerIdPrefix))
            {
                RemoveConflictRevision(context, lowerIdPrefix, revision.Etag);
                AddConflictRevision(context, table, lowerIdPrefix, newEtag);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public unsafe ByteStringContext.InternalScope GetKeyPrefix(DocumentsOperationContext context, LazyStringValue lowerId, out Slice prefixSlice)
        {
            return GetKeyPrefix(context.Allocator, lowerId.Buffer, lowerId.Size, out prefixSlice);
        }

        private void EnsureValidRevisionTable(DocumentsOperationContext context, in RevisionKey revisionKey, ref Table table, ref TableValueReader tvr)
        {
            if (table.IsOwned(tvr.Id) == false)
            {
                // We request to update/remove revision with the wrong collection
                var revision = TableValueToRevision(context, ref tvr);
                var currentCollection = _documentsStorage.ExtractCollectionName(context, revision.Data);

                if (_logger.IsInfoEnabled)
                    _logger.Info($"Expected revision '{revision.Id}' with change vector '{revision.ChangeVector}' from table '{table.Name}' but revision is of collection '{currentCollection.Name}'");

                table = EnsureRevisionTableCreated(context.Transaction.InnerTransaction, currentCollection);

                if (table.IsOwned(tvr.Id) == false || TryReadRevision(table, in revisionKey, out tvr) == false) // this shouldn't happened
                    throw new VoronErrorException(
                        $"Failed to get revision '{revision.Id}' with change vector '{revision.ChangeVector}' of collection '{currentCollection}' from table '{table.Name}'. " +
                        "This should not happen and is likely a bug.");
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal unsafe ByteStringContext.InternalScope GetKeyPrefix(DocumentsOperationContext context, Slice lowerId, out Slice prefixSlice)
        {
            return GetKeyPrefix(context.Allocator, lowerId.Content.Ptr, lowerId.Size, out prefixSlice);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static unsafe ByteStringContext.InternalScope GetKeyPrefix(ByteStringContext allocator, Slice lowerId, out Slice prefixSlice)
        {
            return GetKeyPrefix(allocator, lowerId.Content.Ptr, lowerId.Size, out prefixSlice);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private static unsafe ByteStringContext.InternalScope GetKeyPrefix(ByteStringContext allocator, byte* lowerId, int lowerIdSize, out Slice prefixSlice)
        {
            var scope = allocator.Allocate(lowerIdSize + 1, out ByteString keyMem);

            Memory.Copy(keyMem.Ptr, lowerId, lowerIdSize);
            keyMem.Ptr[lowerIdSize] = SpecialChars.RecordSeparator;

            prefixSlice = new Slice(SliceOptions.Key, keyMem);
            return scope;
        }

        private static ByteStringContext.InternalScope GetLastKey(DocumentsOperationContext context, Slice lowerId, out Slice prefixSlice)
        {
            return GetKeyWithEtag(context, lowerId, long.MaxValue, out prefixSlice);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static ByteStringContext<ByteStringMemoryCache>.InternalScope GetKeyWithEtag(DocumentsOperationContext context, Slice lowerId, long etag, out Slice prefixSlice)
        {
            return GetKeyWithEtag(context.Allocator, lowerId, etag, out prefixSlice);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal static unsafe ByteStringContext<ByteStringMemoryCache>.InternalScope GetKeyWithEtag(ByteStringContext allocator, Slice lowerId, long etag, out Slice prefixSlice)
        {
            var scope = allocator.Allocate(lowerId.Size + 1 + sizeof(long), out ByteString keyMem);

            Memory.Copy(keyMem.Ptr, lowerId.Content.Ptr, lowerId.Size);
            keyMem.Ptr[lowerId.Size] = SpecialChars.RecordSeparator;

            var maxValue = Bits.SwapBytes(etag);
            Memory.Copy(keyMem.Ptr + lowerId.Size + 1, (byte*)&maxValue, sizeof(long));

            prefixSlice = new Slice(SliceOptions.Key, keyMem);
            return scope;
        }

        private static long CountOfRevisions(DocumentsOperationContext context, Slice prefix)
        {
            var numbers = context.Transaction.InnerTransaction.ReadTree(RevisionsCountSlice);
            return numbers.ReadInt64OrDefault(prefix, 0);
        }

        public Document GetRevisionBefore(DocumentsOperationContext context, string id, DateTime max)
        {
            // 'max' is included here, GetRevisionsByDate excludes its bound, and LastModified is kept in ticks
            var before = max == DateTime.MaxValue ? (DateTime?)null : max.AddTicks(1);

            return GetRevisionsByDate(context, id, take: 1, before: before).FirstOrDefault();
        }

        private unsafe Document GetRevisionBefore(DocumentsOperationContext context,
            Parameters parameters,
            string id,
            RevertResult progressResult)
        {
            var foundAfter = false;

            using (DocumentIdWorker.GetLoweredIdSliceFromId(context, id, out Slice lowerId))
            using (GetKeyPrefix(context, lowerId, out Slice prefixSlice))
            using (GetLastKey(context, lowerId, out Slice lastKey))
            {
                // Here we assume a reasonable number of revisions and scan the entire history
                // This is because we want to handle out of order revisions from multiple nodes so the local etag
                // order is different than the last modified order
                Document result = null;
                Document prev = null;
                string collection = null;

                var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
                foreach (var tvr in table.SeekBackwardFrom(RevisionsSchema.Indexes[IdAndEtagSlice], prefixSlice, lastKey, 0))
                {
                    if (collection == null)
                    {
                        var ptr = tvr.Result.Reader.Read((int)RevisionsTable.Document, out var size);
                        var data = new BlittableJsonReaderObject(ptr, size, context);
                        collection = _documentsStorage.ExtractCollectionName(context, data).Name;
                    }

                    var etag = TableValueToEtag((int)RevisionsTable.Etag, ref tvr.Result.Reader);
                    if (etag > parameters.EtagBarrier)
                    {
                        return null;
                    }

                    var lastModified = TableValueToDateTime((int)RevisionsTable.LastModified, ref tvr.Result.Reader);
                    if (lastModified > parameters.Before)
                    {
                        foundAfter = true;
                        continue;
                    }

                    if (lastModified < parameters.MinimalDate)
                    {
                        // this is a very old revision, and we should stop here
                        if (result == null)
                        {
                            // we will take this old revision if no other was found
                            result = TableValueToRevision(context, ref tvr.Result.Reader);
                            prev = result;
                        }
                        break;
                    }

                    if (result == null)
                    {
                        result = TableValueToRevision(context, ref tvr.Result.Reader);
                        prev = result;
                        continue;
                    }

                    if (result.LastModified < lastModified)
                    {
                        prev = result;
                        result = TableValueToRevision(context, ref tvr.Result.Reader);
                        continue;
                    }

                    if (prev.LastModified < lastModified)
                    {
                        prev = TableValueToRevision(context, ref tvr.Result.Reader);
                    }
                }

                if (prev != result)
                {
                    // put at 8:50
                    // conflict at 9:10
                    // resolved at 9:30

                    // revert to 9:00 should work
                    // revert to 9:20 should fail

                    if (prev.Flags.Contain(DocumentFlags.Conflicted) && result.Flags.Contain(DocumentFlags.Conflicted))
                    {
                        // found two successive conflicted revisions, which means we were in a conflicted state.
                        progressResult.Warn(id, $"Skip revert, since the document was conflicted during '{parameters.Before}'.");
                        return null;
                    }
                }

                if (foundAfter == false)
                    return null; // nothing do to, no changes were found

                if (result == null) // no revision before POT was found
                {
                    var count = CountOfRevisions(context, prefixSlice);
                    var revisionsToKeep = GetRevisionsConfiguration(collection).MinimumRevisionsToKeep;
                    if (revisionsToKeep == null || count < revisionsToKeep)
                    {
                        var copy = lowerId.Clone(context.Allocator);

                        // document was created after POT so we need to delete it.
                        return new Document
                        {
                            Flags = DocumentFlags.DeleteRevision,
                            LowerId = context.AllocateStringValue(null, copy.Content.Ptr, copy.Size),
                            Id = context.GetLazyString(id)
                        };
                    }

                    var first = table.SeekOneForwardFromPrefix(RevisionsSchema.Indexes[IdAndEtagSlice], prefixSlice);
                    if (first == null)
                        return null;

                    // document reached max number of revisions. So we take the oldest.
                    progressResult.Warn(id,
                        $"Reverted to oldest revision, since no revision prior to '{parameters.Before}' was found and you reached the maximum number of revisions ({count}).");
                    return TableValueToRevision(context, ref first.Reader);
                }

                return result;
            }
        }

        public async Task<IOperationResult> EnforceConfigurationAsync(Action<IOperationProgress> onProgress,
            EnforceRevisionsConfigurationOperation.Parameters parameters,
           int? maxOpsPerSecond,
           OperationCancelToken token)
        {
            var result = new EnforceConfigurationResult();

            using (var rateGate = maxOpsPerSecond.HasValue
                       ? new RateGate(maxOpsPerSecond.Value, TimeSpan.FromSeconds(1))
                       : null)
            {
                await PerformRevisionsOperationAsync(onProgress, result,
                    (ids, res, tk) => new EnforceRevisionConfigurationCommand(this, ids, res, parameters.IncludeForceCreated, rateGate, tk),
                    parameters, rateGate, token);
            }

            return result;
        }

        public async Task<IOperationResult> AdoptOrphanedAsync(Action<IOperationProgress> onProgress,
            AdoptOrphanedRevisionsOperation.Parameters parameters,
            OperationCancelToken token)
        {
            var result = new AdoptOrphanedRevisionsResult();
            await PerformRevisionsOperationAsync(onProgress, result,
                (ids, res, tk) => new AdoptOrphanedRevisionsCommand(this, ids, result, null, tk),
                parameters, rateGate: null, token);

            return result;
        }

        private bool CanContinueBatch(List<string> idsToCheck, TimeSpan elapsed, JsonOperationContext context)
        {
            if (idsToCheck.Count > 4 * 1024)
                return false;

            if (elapsed > MaxEnforceConfigurationSingleBatchTime)
                return false;

            if (context.AllocatedMemory > SizeLimitInBytes)
                return false;

            return true;
        }

        private async Task PerformRevisionsOperationAsync<TOperationResult>(
            Action<IOperationProgress> onProgress,
            TOperationResult result,
            Func<List<string>, TOperationResult, OperationCancelToken, RevisionsScanningOperationCommand<TOperationResult>> createCommand,
            RevisionsOperationParameters operationParameters,
            RateGate rateGate,
            OperationCancelToken token) where TOperationResult : OperationResult
        {
            var databaseName = _database.Name;
            var nodeTag = _database.ServerStore.NodeTag;
            operationParameters.Validate(databaseName, nodeTag);

            var (collections, startFromEtag, etagBarrier) = operationParameters.Resolve(databaseName, _documentsStorage.GenerateNextEtag);
            if (collections == null)
            {
                // null means - all revisions
                collections = [null];
            }
            else
            {
                foreach (var collection in collections)
                {
                    if (string.IsNullOrEmpty(collection))
                        throw new InvalidOperationException("There is no collection with name which is empty string or 'null'.");
                }
            }
            var parameters = new Parameters
            {
                Before = DateTime.MinValue,
                MinimalDate = DateTime.MinValue,
                EtagBarrier = etagBarrier,
                OnProgress = onProgress,
                LastScannedEtag = startFromEtag
            };

            result.EtagBarriersUsed[databaseName] = etagBarrier;
            result.NodeTags[databaseName] = nodeTag;

            var ids = new List<string>();
            var sw = Stopwatch.StartNew();

            // send initial progress
            parameters.OnProgress?.Invoke(result);

            foreach (var collection in collections)
            {
                // we need to reset the last scanned etag for each collection.
                await PerformRevisionsOperationOnSingleCollectionAsync(collection, ids, sw, createCommand, result, parameters, rateGate, token);

                var previous = result.LastProcessedEtags.GetValueOrDefault(databaseName, 0);
                result.LastProcessedEtags[databaseName] = Math.Max(previous, parameters.LastScannedEtag);
                parameters.LastScannedEtag = etagBarrier;
            }
        }

        private async Task PerformRevisionsOperationOnSingleCollectionAsync<TOperationResult>(
            string collection, List<string> ids, Stopwatch sw,
            Func<List<string>, TOperationResult, OperationCancelToken, RevisionsScanningOperationCommand<TOperationResult>> createCommand,
            TOperationResult result,
            Parameters parameters, RateGate rateGate, OperationCancelToken token)
            where TOperationResult : OperationResult
        {
            var hasMore = true;

            while (hasMore)
            {
                hasMore = false;
                ids.Clear();
                sw.Restart();

                using (_database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext ctx))
                {
                    using (ctx.OpenReadTransaction())
                    {
                        if (GetRevisionsByCollection(ctx, collection, parameters.LastScannedEtag, out var revisions) == false)
                        {
                            /*  there is no collection named like that, or that collection doesn't have any revisions,
                                but we won't throw here because this will fail the whole operation,
                                so we'll just skip this collection.
                             */
                            return;
                        }

                        foreach (var tvr in revisions)
                        {
                            token.ThrowIfCancellationRequested();

                            var state = ShouldProcessNextRevisionId(ctx, ref tvr.Reader, parameters, result, out var id);
                            if (state == NextRevisionIdResult.Break)
                                break;
                            if (state == NextRevisionIdResult.Continue)
                            {
                                if (CanContinueBatch(ids, sw.Elapsed, ctx) == false)
                                {
                                    hasMore = true;
                                    break;
                                }

                                continue;
                            }

                            ids.Add(id);

                            if (CanContinueBatch(ids, sw.Elapsed, ctx) == false)
                            {
                                hasMore = true;
                                break;
                            }
                        }
                    }

                    if (ids.Count > 0)
                    {
                        var moreWork = true;
                        while (moreWork)
                        {
                            token.ThrowIfCancellationRequested();
                            var cmd = createCommand(ids, result, token);
                            await _database.TxMerger.Enqueue(cmd);
                            moreWork = cmd.MoreWork || cmd.NeedWait;

                            if (cmd.NeedWait)
                                await rateGate.WaitToProceedAsync();
                        }
                    }
                }
            }
        }

        private bool GetRevisionsByCollection(DocumentsOperationContext context, string collection, long lastScannedEtag, out IEnumerable<TableValueHolder> revisions)
        {
            revisions = null;
            lastScannedEtag = long.Max(0, lastScannedEtag - 1);

            if (collection == null)
            {
                var allRevisionsTable = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
                revisions = allRevisionsTable.SeekBackwardFrom(RevisionsSchema.FixedSizeIndexes[AllRevisionsEtagsSlice], lastScannedEtag);
                return true;
            }

            var collectionName = _documentsStorage.GetCollection(collection, throwIfDoesNotExist: false) ?? new CollectionName(collection);
            var tableName = collectionName.GetTableName(CollectionTableType.Revisions);
            var collectionRevisionsTable = context.Transaction.InnerTransaction.OpenTable(RevisionsSchema, tableName);
            if (collectionRevisionsTable != null) // there are existing revisions for that collection
            {
                revisions = collectionRevisionsTable.SeekBackwardFrom(RevisionsSchema.FixedSizeIndexes[CollectionRevisionsEtagsSlice], lastScannedEtag);
                return true;
            }

            return false;
        }

        private static readonly RevisionsCollectionConfiguration ZeroConfiguration = new RevisionsCollectionConfiguration
        {
            MinimumRevisionsToKeep = 0
        };

        public void ForceDeleteAllRevisionsFor(DocumentsOperationContext context, string id, DocumentFlags tombstoneFlags = DocumentFlags.None)
        {
            using (DocumentIdWorker.GetLoweredIdSliceFromId(context, id, out Slice lowerId))
            using (GetKeyPrefix(context, lowerId, out Slice prefixSlice))
            {
                var collectionName = GetCollectionFor(context, prefixSlice);
                if (collectionName == null)
                {
                    if (_logger.IsInfoEnabled)
                        _logger.Info($"Tried to delete all revisions for '{id}' but no revisions found.");
                    return;
                }

                ForceDeleteAllRevisionsFor(context, lowerId, prefixSlice, collectionName, maxDeletesUponUpdate: null, shouldSkip: null, tombstoneFlags);
            }
        }

        private (bool MoreWork, long Deleted) ForceDeleteAllRevisionsFor(DocumentsOperationContext context, Slice lowerId, Slice prefixSlice, CollectionName collectionName, long? maxDeletesUponUpdate,
            Func<Document, bool> shouldSkip, DocumentFlags tombstoneFlags = DocumentFlags.None)
        {
            return ForceDeleteAllRevisionsFor(context, lowerId, prefixSlice, collectionName,
                (table, result) => GetAllRevisions(context, table, prefixSlice, maxDeletesUponUpdate, shouldSkip, result), tombstoneFlags);
        }

        private (bool MoreWork, long Deleted) ForceDeleteAllRevisionsFor(DocumentsOperationContext context, Slice lowerId, Slice prefixSlice, CollectionName collectionName, long maxDeletesUponUpdate,
            long etagBarrier, DocumentFlags tombstoneFlags = DocumentFlags.None)
        {
            return ForceDeleteAllRevisionsFor(context, lowerId, prefixSlice, collectionName, GetRevisions, tombstoneFlags);

            IEnumerable<Document> GetRevisions(Table table, DeleteOldRevisionsResult result)
            {
                var revisions = GetAllRevisions(context, table, prefixSlice, maxDeletesUponUpdate, shouldSkip: null, result);
                foreach (var r in revisions)
                {
                    var etag = r.Etag;
                    if (etag > etagBarrier)
                    {
                        r.Dispose();
                        yield break;
                    }

                    yield return r;

                    if (etag == etagBarrier)
                    {
                        /*
                        for not stopping on maxDeletesUponUpdate instead of etagBarrier
                        in case of the last revision is the 1024's revision,
                        otherwise the original GetAllRevisions(context, table, prefixSlice, maxDeletesUponUpdate, shouldSkip: null, result)
                        will try to get the 1025 revision (altought it isnt relevant for us because it etag is greater then the etagBarrier)
                        and will yield break with `result.HasMore` true, when it should be false
                        */
                        yield break;
                    }

                    if (context.CanContinueTransaction == false)
                    {
                        result.HasMore = true;
                        yield break;
                    }
                }
            }
        }

        private (bool MoreWork, long Deleted) ForceDeleteAllRevisionsFor(DocumentsOperationContext context, Slice lowerId, Slice prefixSlice, CollectionName collectionName,
            Func<Table, DeleteOldRevisionsResult, IEnumerable<Document>> getRevisions, DocumentFlags tombstoneFlags = DocumentFlags.None)
        {
            var revisionsPreviousCount = GetRevisionsCount(context, prefixSlice);
            if (revisionsPreviousCount == 0)
            {
                return (false, Deleted: 0);
            }

            var table = EnsureRevisionTableCreated(context.Transaction.InnerTransaction, collectionName);
            var newEtag = _documentsStorage.GenerateNextEtag();
            var changeVector = _documentsStorage.GetNewChangeVector(context, newEtag);

            var lastModifiedTicks = _database.Time.GetUtcNow().Ticks;
            var result = new DeleteOldRevisionsResult() { PreviousCount = revisionsPreviousCount };
            var revisionsToDelete = getRevisions.Invoke(table, result);
            var deleted = DeleteRevisionsInternal(context, table, prefixSlice, collectionName, changeVector, lastModifiedTicks, revisionsToDelete,
                result, tombstoneFlags);

            result.Remaining = revisionsPreviousCount - deleted;
            var moreWork = result.HasMore && result.Remaining > 0;

            if (result.Remaining == 0)
            {
                // remove the HasRevisions flag
                using var doc = context.DocumentDatabase.DocumentsStorage.Get(context, lowerId, DocumentFields.Data | DocumentFields.Id);
                if (doc != null)
                    context.DocumentDatabase.DocumentsStorage.Put(context, doc.Id, expectedChangeVector: null, document: doc.Data.Clone(context), nonPersistentFlags: NonPersistentDocumentFlags.ByEnforceRevisionConfiguration);
            }

            return (moreWork, deleted);
        }

        internal long EnforceConfigurationFor(DocumentsOperationContext context, string id, bool skipForceCreated, ref bool moreWork)
        {
            moreWork = false;

            using (DocumentIdWorker.GetLoweredIdSliceFromId(context, id, out var lowerId))
            using (GetKeyPrefix(context, lowerId, out var lowerIdPrefix))
            {
                var collectionName = GetCollectionFor(context, lowerIdPrefix);
                if (collectionName == null)
                {
                    if (_logger.IsInfoEnabled)
                        _logger.Info($"Tried to delete revisions for '{id}' but no revisions found.");
                    return 0;
                }

                var table = EnsureRevisionTableCreated(context.Transaction.InnerTransaction, collectionName);
                var newEtag = _documentsStorage.GenerateNextEtag();
                var changeVector = _documentsStorage.GetNewChangeVector(context, newEtag);
                var lastModifiedTicks = _database.Time.GetUtcNow().Ticks;

                var local = _documentsStorage.GetDocumentOrTombstone(context, lowerId, throwOnConflict: false, fields: DocumentFields.Default);
                var deletedDoc = local.Document == null;

                var configuration = GetRevisionsConfiguration(collectionName.Name, deleteRevisionsWhenNoCofiguration: true);

                var result = DeleteOldRevisions(context, table, lowerIdPrefix, collectionName, configuration,
                    NonPersistentDocumentFlags.ByEnforceRevisionConfiguration,
                    changeVector, lastModifiedTicks, deletedDoc, skipForceCreated);

                var needToDeleteMore = result.HasMore;
                var prevRevisionsCount = result.PreviousCount;
                var currentRevisionsCount = result.Remaining;

                moreWork = needToDeleteMore && currentRevisionsCount > 0;

                if (currentRevisionsCount == 0)
                {
                    var res = _documentsStorage.GetDocumentOrTombstone(context, lowerId, throwOnConflict: false);
                    // need to strip the HasRevisions flag from the document/tombstone
                    if (res.Tombstone != null)
                        _documentsStorage.Delete(context, lowerId, id, null, nonPersistentFlags: NonPersistentDocumentFlags.ByEnforceRevisionConfiguration);

                    if (res.Document != null)
                        _documentsStorage.Put(context, id, null, res.Document.Data.Clone(context),
                            nonPersistentFlags: NonPersistentDocumentFlags.ByEnforceRevisionConfiguration);
                }

                return prevRevisionsCount - currentRevisionsCount;
            }
        }

        internal bool AdoptOrphanedFor(DocumentsOperationContext context, string id, DocumentFlags additionalFlags = DocumentFlags.None)
        {
            using (DocumentIdWorker.GetLoweredIdSliceFromId(context, id, out var lowerId))
            using (GetKeyPrefix(context, lowerId, out var lowerIdPrefix))
            {
                var collectionName = GetCollectionFor(context, lowerIdPrefix);
                if (collectionName == null)
                {
                    if (_logger.IsInfoEnabled)
                        _logger.Info($"Tried to delete revisions for '{id}' but no collection was found.");
                    return false;
                }


                if (ShouldAdoptRevision(context, lowerId, lowerIdPrefix, collectionName, out var table, out var lastRevision))
                {
                    var lastModifiedTicks = _database.Time.GetUtcNow().Ticks;
                    CreateDeletedRevision(context, table, id, collectionName, lastModifiedTicks, lastRevision.Flags | additionalFlags);
                    return true;
                }

                return false;
            }
        }

        private unsafe void CreateDeletedRevision(DocumentsOperationContext context, Table table, string id, CollectionName collectionName,
            long lastModifiedTicks, DocumentFlags flags)
        {
            var deleteRevisionDocument = context.ReadObject(new DynamicJsonValue
            {
                [Constants.Documents.Metadata.Key] = new DynamicJsonValue
                {
                    [Constants.Documents.Metadata.Collection] = collectionName.Name
                }
            }, "RevisionsBin");

            var newEtag = _database.DocumentsStorage.GenerateNextEtag();
            var changeVector = _documentsStorage.GetNewChangeVector(context, newEtag);

            Debug.Assert(changeVector != null, "Change vector must be set");
            flags = flags.Strip(DocumentFlags.HasAttachments);
            flags |= DocumentFlags.HasRevisions;

            using (BuildRevisionKeys(context, changeVector, id, out RevisionKeys keys))
            {
                using var _ = GetKeyPrefix(context, keys.Slices.LowerId, out Slice lowerIdPrefix);
                var newEtagSwapBytes = Bits.SwapBytes(newEtag);
                WriteRevisionTableRecord(context, table, in keys, new RevisionsTableRow
                {
                    EtagSwapBytes = newEtagSwapBytes,
                    DocumentPtr = deleteRevisionDocument.BasePointer,
                    DocumentSize = deleteRevisionDocument.Size,
                    Flags = DocumentFlags.DeleteRevision | flags,
                    DeletedEtagOrMarker = newEtagSwapBytes,
                    LastModifiedTicks = lastModifiedTicks,
                    TransactionMarker = context.GetTransactionMarker(),
                    ResolvedField = flags.Contain(DocumentFlags.Resolved) ? (int)DocumentFlags.Resolved : 0,
                    FullChangeVector = changeVector
                }, isInsert: true);

                UpdateRevisionCountsByOne(context, flags, lowerIdPrefix, table, newEtag);
            }
        }

        private sealed class Parameters
        {
            public DateTime Before;
            public DateTime MinimalDate;
            public long EtagBarrier;
            public long LastScannedEtag;
            public readonly LruHashSet<string> ScannedIds = new LruHashSet<string>(64 * 1024);
            public Action<IOperationProgress> OnProgress;
        }

        public Task<IOperationResult> RevertRevisions(DateTime before, TimeSpan window, Action<IOperationProgress> onProgress, OperationCancelToken token)
        {
            return RevertRevisions(new RevertRevisionsRequest { Time = before, WindowInSec = (long)window.TotalSeconds }, onProgress, token);
        }

        public Task RevertDocumentsToRevisionsAsync(Dictionary<string, string> idToChangeVector, OperationCancelToken token)
        {
            if (idToChangeVector.Count == 0)
                return Task.CompletedTask;

            return _database.TxMerger.Enqueue(new RevertDocumentsCommand(idToChangeVector, token));
        }

        public async Task<IOperationResult> RevertRevisions(RevertRevisionsRequest request, Action<IOperationProgress> onProgress, OperationCancelToken token)
        {
            var databaseName = _database.Name;
            var nodeTag = _database.ServerStore.NodeTag;
            request.Validate(databaseName, _database.ServerStore.NodeTag);

            var before = request.Time;
            var window = TimeSpan.FromSeconds(request.WindowInSec);
            var (collections, startFromEtag, etagBarrier) = request.Resolve(databaseName, _documentsStorage.GenerateNextEtag);
            var result = new RevertResult();
            result.EtagBarriersUsed[databaseName] = etagBarrier;
            result.NodeTags[databaseName] = nodeTag;

            var parameters = new Parameters
            {
                Before = before,
                MinimalDate = before.Add(-window), // since the documents/revisions are not sorted by date, stop searching if we reached this date.
                EtagBarrier = etagBarrier,
                OnProgress = onProgress,
                LastScannedEtag = startFromEtag
            };

            collections ??= [null]; // revert all collections

            foreach (var collection in collections)
            {
                var list = new List<Document>();

                await RevertRevisionsInternal(list, collection, parameters, onProgress, result, token);

                var current = result.LastProcessedEtags.TryGetValue(databaseName, out var existing) ? existing : 0;
                result.LastProcessedEtags[databaseName] = Math.Max(current, parameters.LastScannedEtag);
                parameters.LastScannedEtag = etagBarrier;
            }

            return result;
        }

        private async Task RevertRevisionsInternal(List<Document> list, string collection, Parameters parameters, Action<IOperationProgress> onProgress, RevertResult result, OperationCancelToken token)
        {
            // send initial progress
            parameters.OnProgress?.Invoke(result);

            var hasMore = true;
            while (hasMore)
            {
                token.Delay();

                using (_database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext writeCtx))
                {
                    hasMore = PrepareRevertedRevisions(writeCtx, parameters, result, list, collection, token);
                    await WriteRevertedRevisions(list, parameters, token);
                }
            }
        }

        private async Task WriteRevertedRevisions(List<Document> list, Parameters parameters, OperationCancelToken token)
        {
            if (list.Count == 0)
                return;

            await _database.TxMerger.Enqueue(new RevertDocumentsCommand(list, parameters.EtagBarrier, token));

            list.Clear();
        }

        private bool PrepareRevertedRevisions(DocumentsOperationContext writeCtx, Parameters parameters, RevertResult result, List<Document> list, string collection, OperationCancelToken token)
        {
            var endEtag = parameters.LastScannedEtag - 1;

            using (_database.DocumentsStorage.ContextPool.AllocateOperationContext(out DocumentsOperationContext readCtx))
            using (readCtx.OpenReadTransaction())
            {
                IEnumerable<Table.TableValueHolder> tvrs = null;
                if (collection != null)
                {
                    var collectionName = _documentsStorage.GetCollection(collection, throwIfDoesNotExist: false);
                    if (collectionName == null)
                    {
                        var msg = $"Tried to revert revisions in the collection '{collection}' which does not exist";
                        if (_logger.IsInfoEnabled)
                            _logger.Info(msg);
                        result.WarnAboutFailedCollection(msg);
                        return false;
                    }
                    var tableName = collectionName.GetTableName(CollectionTableType.Revisions);
                    var revisions = readCtx.Transaction.InnerTransaction.OpenTable(RevisionsSchema, tableName);
                    if (revisions == null)
                    {
                        var msg = $"Collection '{collection}' doesn't have any revisions.";
                        if (_logger.IsInfoEnabled)
                            _logger.Info(msg);
                        result.WarnAboutFailedCollection(msg);
                        return false;
                    }

                    tvrs = revisions.SeekBackwardFrom(RevisionsSchema.FixedSizeIndexes[CollectionRevisionsEtagsSlice], endEtag);
                }
                else
                {
                    var revisions = new Table(RevisionsSchema, readCtx.Transaction.InnerTransaction);
                    tvrs = revisions.SeekBackwardFrom(RevisionsSchema.FixedSizeIndexes[AllRevisionsEtagsSlice], endEtag);
                }

                foreach (var tvr in tvrs)
                {
                    token.ThrowIfCancellationRequested();

                    var state = ShouldProcessNextRevisionId(readCtx, ref tvr.Reader, parameters, result, out var id);
                    if (state == NextRevisionIdResult.Break)
                        break;
                    if (state == NextRevisionIdResult.Continue)
                        continue;

                    RestoreRevision(readCtx, writeCtx, parameters, id, result, list);

                    if (readCtx.AllocatedMemory + writeCtx.AllocatedMemory > SizeLimitInBytes)
                    {
                        return true;
                    }
                }

                return false;
            }
        }

        private enum NextRevisionIdResult
        {
            Break,
            Continue,
            Found
        }

        private NextRevisionIdResult ShouldProcessNextRevisionId(DocumentsOperationContext context, ref TableValueReader reader, Parameters parameters, OperationResult result, out LazyStringValue id)
        {
            result.ScannedRevisions++;

            if (result.ScannedRevisions % 1024 == 0)
                parameters.OnProgress?.Invoke(result);

            id = TableValueToId(context, (int)RevisionsTable.Id, ref reader);
            var etag = TableValueToEtag((int)RevisionsTable.Etag, ref reader);
            parameters.LastScannedEtag = etag;

            if (parameters.ScannedIds.Add(id) == false)
                return NextRevisionIdResult.Continue;

            result.ScannedDocuments++;

            if (etag > parameters.EtagBarrier)
            {
                result.Warn(id, "This document wouldn't be processed, because it changed after the process started.");
                return NextRevisionIdResult.Continue;
            }

            if (_documentsStorage.ConflictsStorage.HasConflictsFor(context, id))
            {
                result.Warn(id, "The document is conflicted and wouldn't be processed.");
                return NextRevisionIdResult.Continue;
            }

            var date = TableValueToDateTime((int)RevisionsTable.LastModified, ref reader);
            if (date < parameters.MinimalDate)
                return NextRevisionIdResult.Break;

            if (result.ScannedDocuments % 1024 == 0)
                parameters.OnProgress?.Invoke(result);

            return NextRevisionIdResult.Found;
        }

        private void RestoreRevision(DocumentsOperationContext readCtx,
            DocumentsOperationContext writeCtx,
            Parameters parameters,
            LazyStringValue id,
            RevertResult result,
            List<Document> list)
        {
            var revision = GetRevisionBefore(readCtx, parameters, id, result);
            if (revision == null)
                return;

            result.RevertedDocuments++;

            revision.Data = revision.Flags.Contain(DocumentFlags.DeleteRevision) ? null : revision.Data?.Clone(writeCtx);
            revision.LowerId = writeCtx.GetLazyString(revision.LowerId);
            revision.Id = writeCtx.GetLazyString(revision.Id);

            list.Add(revision);
        }

        internal sealed class RevertDocumentsCommand : MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>
        {
            private readonly List<Document> _list;
            private readonly long? _etagBarrier;
            private readonly Dictionary<string, string> _idToChangeVector;
            private readonly CancellationToken _token;

            public RevertDocumentsCommand(List<Document> list, long? etagBarrier, OperationCancelToken token)
            {
                _list = list;
                _etagBarrier = etagBarrier;
                _token = token.Token;
            }

            public RevertDocumentsCommand(Dictionary<string, string> idToChangeVector, OperationCancelToken token) : this(new List<Document>(), etagBarrier: null, token)
            {
                _idToChangeVector = idToChangeVector;
            }

            protected override long ExecuteCmd(DocumentsOperationContext context)
            {
                var documentsStorage = context.DocumentDatabase.DocumentsStorage;

                if (_idToChangeVector != null)
                {
                    // Verify matching for all ids and cvs
                    foreach (var (id, cv) in _idToChangeVector)
                    {
                        var revision = VerifyAndGetRevision(context, id, cv);
                        _list.Add(revision);
                    }
                }

                foreach (var document in _list)
                {
                    if (_etagBarrier.HasValue)
                    {
                        // this protects against ourselves, if we already reverted the document
                        var current = documentsStorage.GetDocumentOrTombstone(context, document.Id, DocumentFields.Default, throwOnConflict: false);
                        using (current.Document)
                        using (current.Tombstone)
                        {
                            var currentEtag = current.Document?.Etag ?? current.Tombstone?.Etag ?? 0;
                            var currentFlags = current.Document?.Flags ?? current.Tombstone?.Flags ?? DocumentFlags.None;
                            if (currentEtag > _etagBarrier.Value && currentFlags.HasFlag(DocumentFlags.Reverted))
                                continue;
                        }
                    }

                    _token.ThrowIfCancellationRequested();
                    var flags = document.Flags.Strip(DocumentFlags.Revision | DocumentFlags.Conflicted | DocumentFlags.Resolved | DocumentFlags.FromClusterTransaction | DocumentFlags.FromReplication) | DocumentFlags.Reverted;

                    if (document.Data != null)
                    {
                        CollectionName collectionName = RemoveOldMetadataInfo(context, documentsStorage, document);
                        InsertNewMetadataInfo(context, documentsStorage, document, collectionName);

                        documentsStorage.Put(context, document.Id, null, document.Data, flags: flags);
                    }
                    else
                    {
                        using (DocumentIdWorker.GetLoweredIdSliceFromId(context, document.Id, out Slice lowerId))
                        {
                            documentsStorage.Delete(context, lowerId, document.Id, null, changeVector: documentsStorage.GetNewChangeVector(context).ChangeVector, newFlags: flags);
                        }

                        documentsStorage.RevisionsStorage.AdoptOrphanedFor(context, document.Id, DocumentFlags.Reverted);
                    }
                }

                return _list.Count;
            }

            private Document VerifyAndGetRevision(DocumentsOperationContext context, string id, string cv)
            {
                if (string.IsNullOrEmpty(id))
                    throw new ArgumentException($"Document id is null or empty");

                if (string.IsNullOrEmpty(cv))
                    throw new ArgumentException($"Change Vector is null or empty");

                RevisionsStorage revisionsStorage = context.DocumentDatabase.DocumentsStorage.RevisionsStorage;
                var table = new Table(revisionsStorage.RevisionsSchema, context.Transaction.InnerTransaction);
                using (BuildRevisionKey(context, cv, out RevisionKey revisionKey, strict: false))
                {
                    if (revisionsStorage.TryReadRevision(table, in revisionKey, out TableValueReader tvr) == false)
                        throw new InvalidOperationException($"Revision with the cv \"{cv}\" doesn't exist (id: '{id}')");

                    var revision = TableValueToRevision(context, ref tvr, DocumentFields.Id | DocumentFields.LowerId | DocumentFields.ChangeVector | DocumentFields.Data);

                    if (revision.Id != id)
                        throw new InvalidOperationException($"Revision with the cv \"{cv}\" doesn't belong to the doc \"{id}\" but to the doc \"{revision.Id}\"");

                    return revision;
                }
            }

            private static void InsertNewMetadataInfo(DocumentsOperationContext context, DocumentsStorage documentsStorage, Document document, CollectionName collectionName)
            {
                documentsStorage.AttachmentsStorage.PutAttachmentRevert(context, document.Id, document.Data, out bool has);
                RevertCounters(context, documentsStorage, document, collectionName);

                document.Data = RevertSnapshotFlags(context, document.Data, document.Id);
            }

            private static void RevertCounters(DocumentsOperationContext context, DocumentsStorage documentsStorage, Document document, CollectionName collectionName)
            {
                if (document.TryGetMetadata(out BlittableJsonReaderObject metadata) &&
                    metadata.TryGet(Constants.Documents.Metadata.RevisionCounters, out BlittableJsonReaderObject counters))
                {
                    var counterNames = counters.GetPropertyNames();

                    foreach (var cn in counterNames)
                    {
                        var val = counters.TryGetMember(cn, out object value);
                        documentsStorage.CountersStorage.PutCounter(context, document.Id, collectionName.Name, cn, (long)value);
                    }
                }
            }

            private static CollectionName RemoveOldMetadataInfo(DocumentsOperationContext context, DocumentsStorage documentsStorage, Document document)
            {
                documentsStorage.AttachmentsStorage.DeleteAttachmentBeforeRevert(context, document.LowerId);
                var collectionName = documentsStorage.ExtractCollectionName(context, document.Data);
                documentsStorage.CountersStorage.DeleteCountersForDocument(context, document.Id, collectionName);

                return collectionName;
            }

            public override IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, MergedTransactionCommand<DocumentsOperationContext, DocumentsTransaction>> ToDto(DocumentsOperationContext context)
            {
                return new RevertDocumentsCommandDto(_list, _etagBarrier);
            }
        }

        internal sealed class RevertDocumentsCommandDto : IReplayableCommandDto<DocumentsOperationContext, DocumentsTransaction, RevertDocumentsCommand>
        {
            public readonly List<Document> List;
            public readonly long? EtagBarrier;

            public RevertDocumentsCommandDto(List<Document> list, long? etagBarrier)
            {
                List = list;
                EtagBarrier = etagBarrier;
            }

            public RevertDocumentsCommand ToCommand(DocumentsOperationContext context, DocumentDatabase database)
            {
                return new RevertDocumentsCommand(List, EtagBarrier, OperationCancelToken.None);
            }
        }

        public long GetRevisionsCount(DocumentsOperationContext context, string id)
        {
            using (DocumentIdWorker.GetLoweredIdSliceFromId(context, id, out Slice lowerId))
            using (GetKeyPrefix(context, lowerId, out Slice prefixSlice))
            {
                return GetRevisionsCount(context, prefixSlice);
            }
        }

        public long GetRevisionsCount(DocumentsOperationContext context, Slice id)
        {
            var count = CountOfRevisions(context, id);
            return count;
        }

        /// <summary>
        /// Lazily returns every revision of a document, newest etag first. Paging is left to the caller,
        /// which needs to count what it keeps rather than what it reads.
        /// </summary>
        public IEnumerable<Document> GetRevisionsInReverseEtagOrder(DocumentsOperationContext context, string id)
        {
            using (DocumentIdWorker.GetLoweredIdSliceFromId(context, id, out Slice lowerId))
            using (GetKeyPrefix(context, lowerId, out Slice prefixSlice))
            using (GetLastKey(context, lowerId, out Slice lastKey))
            {
                foreach (var revision in GetRevisions(context, prefixSlice, lastKey, start: 0, take: long.MaxValue))
                    yield return revision;
            }
        }

        public (Document[] Revisions, long Count) GetRevisions(DocumentsOperationContext context, string id, long start, long take)
        {
            using (DocumentIdWorker.GetLoweredIdSliceFromId(context, id, out Slice lowerId))
            using (GetKeyPrefix(context, lowerId, out Slice prefixSlice))
            using (GetLastKey(context, lowerId, out Slice lastKey))
            {
                var revisions = GetRevisions(context, prefixSlice, lastKey, start, take).ToArray();
                var count = CountOfRevisions(context, prefixSlice);
                return (revisions, count);
            }
        }

        /// <summary>
        /// Returns revisions for a document ordered by LastModified descending (newest first).
        /// When <paramref name="before"/> is specified, only returns revisions with LastModified &lt; before.
        ///
        /// Because revisions from multiple cluster nodes may arrive out of order, the local etag
        /// order can differ from the LastModified order. To provide correct date-based paging,
        /// this method scans all revisions for the document (reading only LastModified from each
        /// table entry without materializing full Documents), uses a PriorityQueue to collect the
        /// top <paramref name="take"/> entries by newest date, then materializes only those.
        /// </summary>
        public IEnumerable<Document> GetRevisionsByDate(DocumentsOperationContext context, string id, int take = int.MaxValue, DateTime? before = null)
        {
            using (DocumentIdWorker.GetLoweredIdSliceFromId(context, id, out Slice lowerId))
            using (GetKeyPrefix(context, lowerId, out Slice prefixSlice))
            using (GetLastKey(context, lowerId, out Slice lastKey))
            {
                var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);

                // Collect the top 'take' revisions by LastModified (newest first).
                // We use a min-heap (PriorityQueue) so the smallest (oldest) date is always
                // at the top. When the queue exceeds 'take', we dequeue the oldest, keeping
                // only the newest 'take' entries. We store the change vector string to
                // re-fetch the full Document only for the entries that made it through.
                // The etag breaks ties, or revisions sharing a LastModified come back in an
                // arbitrary order. They share it whenever one transaction writes a document twice.
                var heap = new PriorityQueue<string, (DateTime LastModified, long Etag)>();

                foreach (var tvr in table.SeekBackwardFrom(RevisionsSchema.Indexes[IdAndEtagSlice], prefixSlice, lastKey, 0))
                {
                    var lastModified = TableValueToDateTime((int)RevisionsTable.LastModified, ref tvr.Result.Reader);

                    if (before.HasValue && lastModified >= before.Value)
                        continue;

                    var etag = TableValueToEtag((int)RevisionsTable.Etag, ref tvr.Result.Reader);
                    var cv = ReadChangeVectorFromTvr(context, ref tvr.Result.Reader);

                    if (heap.Count < take)
                    {
                        heap.Enqueue(cv, (lastModified, etag));
                    }
                    else
                    {
                        heap.EnqueueDequeue(cv, (lastModified, etag));
                    }
                }

                // Dequeue min-first into an array, filling from the end for newest-first order
                var results = new string[heap.Count];
                var idx = results.Length - 1;
                while (heap.TryDequeue(out var cv, out _))
                    results[idx--] = cv;

                // Materialize only the selected revisions
                foreach (var cv in results)
                {
                    var revision = GetRevision(context, cv);
                    if (revision != null)
                        yield return revision;
                }
            }
        }

        /// <summary>
        /// The 24-byte primary key of the revision in base64url (32 characters), or null when the revision is missing or is
        /// still stored under its legacy key, which a snapshot token cannot reference.
        /// </summary>
        internal string GetRevisionTokenKey(DocumentsOperationContext context, string changeVector)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
            using (BuildRevisionKey(context, changeVector, out RevisionKey key, strict: false))
            {
                if (key.PrefixedHash.Size != RevisionKeySize || table.VerifyKeyExists(key.PrefixedHash) == false)
                    return null;

                return Base64Url.EncodeToString(key.PrefixedHash.AsReadOnlySpan());
            }
        }

        /// <summary>
        /// The revision whose primary key is <paramref name="tokenKey"/> (see <see cref="GetRevisionTokenKey"/>), or null.
        /// </summary>
        internal unsafe Document GetRevisionByTokenKey(DocumentsOperationContext context, ReadOnlySpan<char> tokenKey)
        {
            Span<byte> bytes = stackalloc byte[RevisionKeySize];
            if (Base64Url.TryDecodeFromChars(tokenKey, bytes, out var written) == false || written != RevisionKeySize)
                return null;

            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
            fixed (byte* ptr = bytes)
            using (Slice.External(context.Allocator, ptr, RevisionKeySize, out Slice key))
            {
                if (table.ReadByKey(key, out TableValueReader tvr) == false)
                    return null;

                return TableValueToRevision(context, ref tvr);
            }
        }

        /// <summary>
        /// Force-creates a revision for the given document, adding <see cref="DocumentFlags.HasRevisions"/>
        /// if it is missing. Returns the document, or <c>null</c> if it does not exist;
        /// <paramref name="revisionCreated"/> is false when a revision is already stored for the document's
        /// current change vector, which is what the put dedupes on - not the content.
        /// <paramref name="additionalField"/> is written into the revision only.
        /// The returned document's <see cref="Document.Data"/> points at memory the put replaced - read only its metadata.
        /// <paramref name="keepDocumentLastModified"/> is false only for the batch command, which has
        /// always re-dated the document when adding the flag.
        /// </summary>
        public Document ForceCreateRevision(DocumentsOperationContext context, string documentId,
            out bool revisionCreated, string additionalField = null, object additionalValue = null,
            bool keepDocumentLastModified = true)
        {
            revisionCreated = false;

            var document = _documentsStorage.Get(context, documentId);
            if (document == null)
                return null;

            var clonedData = document.Data.Clone(context);

            if (document.Flags.Contain(DocumentFlags.HasRevisions) == false)
            {
                document.Flags |= DocumentFlags.HasRevisions;

                var putResult = _documentsStorage.Put(context, document.Id,
                    document.ChangeVector,
                    clonedData,
                    lastModifiedTicks: keepDocumentLastModified ? document.LastModified.Ticks : null,
                    flags: document.Flags,
                    nonPersistentFlags: NonPersistentDocumentFlags.SkipRevisionCreation);

                document.ChangeVector = putResult.ChangeVector;
                document.LastModified = putResult.LastModified;
            }

            if (additionalField != null)
            {
                clonedData.Modifications = new DynamicJsonValue(clonedData)
                {
                    [additionalField] = additionalValue
                };

                clonedData = context.ReadObject(clonedData, documentId);
            }

            revisionCreated = Put(context, document.Id,
                clonedData,
                document.Flags,
                nonPersistentFlags: NonPersistentDocumentFlags.ForceRevisionCreation,
                context.GetChangeVector(document.ChangeVector),
                document.LastModified.Ticks);

            return document;
        }

        private IEnumerable<Document> GetRevisions(DocumentsOperationContext context, Slice prefixSlice, Slice lastKey, long start, long take)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
            foreach (var tvr in table.SeekBackwardFrom(RevisionsSchema.Indexes[IdAndEtagSlice], prefixSlice, lastKey, start))
            {
                if (take-- <= 0)
                    yield break;

                var document = TableValueToRevision(context, ref tvr.Result.Reader);
                yield return document;
            }
        }

        public void GetLatestRevisionsBinEntry(DocumentsOperationContext context, out string latestChangeVector)
        {
            latestChangeVector = null;
            foreach (var entry in GetRevisionsBinEntries(context, 0, 1))
            {
                latestChangeVector = entry.ChangeVector;
            }
        }

        public IEnumerable<Document> GetRevisionsBinEntries(DocumentsOperationContext context, long skip, long take)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);

            foreach (var tvr in table.SeekBackwardFrom(RevisionsSchema.Indexes[DeleteRevisionEtagSlice], null, Slices.AfterAllKeys, skip))
            {
                if (take-- <= 0)
                    yield break;

                var etag = TableValueToEtag((int)RevisionsTable.DeletedEtag, ref tvr.Result.Reader);
                if (etag == NotDeletedRevisionMarker)
                    yield break;

                using (TableValueToSlice(context, (int)RevisionsTable.LowerId, ref tvr.Result.Reader, out Slice lowerId))
                {
                    if (IsRevisionsBinEntry(context, table, lowerId, etag) == false)
                        continue;
                }

                yield return TableValueToRevision(context, ref tvr.Result.Reader);
            }
        }

        public List<(string Id, long Etag)> GetDeletedRevisionsIds(DocumentsOperationContext context, DateTime before,
            long batchSize, ref long lastEtag, CancellationToken token)
        {
            var ids = new List<(string Id, long Etag)>();
            var count = 0L;
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
            using var _ = GetEtagAsSlice(context, lastEtag, out var startSlice);

            foreach (var result in table.SeekForwardFrom(RevisionsSchema.Indexes[DeleteRevisionEtagSlice], startSlice, 0))
            {
                ref var reader = ref result.Result.Reader;
                var deleteRevision = TableValueToRevision(context, ref reader, DocumentFields.Id);
                var deletedEtag = TableValueToEtag((int)RevisionsTable.DeletedEtag, ref reader);
                lastEtag = deletedEtag;
                if (deleteRevision.LastModified >= before)
                    break;

                ids.Add((deleteRevision.Id, deletedEtag));

                if (count++ > batchSize || token.IsCancellationRequested)
                    break;
            }

            return ids;
        }

        public static long ReadLastRevisionsBinCleanerLastEtag(Transaction tx)
        {
            if (tx == null)
                throw new InvalidOperationException("No active transaction found in the context, and at least read transaction is needed");
            var tree = tx.ReadTree(DocumentsStorage.GlobalTreeSlice);

            // When we start passing the revisions (forward - from the oldest) on DeleteRevisionEtagSlice index,
            // we want to skip the revisions with key 0, because they are not relevant (not 'Delete Revisions').
            // so we start from etag (key) 1.
            return tree.ReadInt64OrDefault(DocumentsStorage.RevisionsBinCleanerLastEtag, 1);
        }

        public static unsafe void SetLastRevisionsBinCleanerLastEtag(DocumentsOperationContext context, long etag)
        {
            var tree = context.Transaction.InnerTransaction.CreateTree(GlobalTreeSlice);
            using (Slice.External(context.Allocator, (byte*)&etag, sizeof(long), out Slice etagSlice))
                tree.Add(RevisionsBinCleanerLastEtag, etagSlice);
        }

        private bool IsRevisionsBinEntry(DocumentsOperationContext context, Table table, Slice lowerId, long revisionsBinEntryEtag)
        {
            var local = _documentsStorage.Get(context, lowerId, fields: DocumentFields.Default, throwOnConflict: false);
            if (local != null) // doc isn't deleted, so it shouldnt be on the revisions bin
                return false;

            using (GetKeyPrefix(context, lowerId, out Slice prefixSlice))
            using (GetLastKey(context, lowerId, out Slice lastKey))
            {
                var tvr = table.SeekOneBackwardFrom(RevisionsSchema.Indexes[IdAndEtagSlice], prefixSlice, lastKey);
                if (tvr == null)
                {
                    Debug.Assert(false, "Cannot happen.");
                    return true;
                }

                var etag = TableValueToEtag((int)RevisionsTable.Etag, ref tvr.Reader);
                var flags = TableValueToFlags((int)RevisionsTable.Flags, ref tvr.Reader);

                context.Transaction.InnerTransaction.ForgetAbout(tvr.Reader.Id);

                Debug.Assert(revisionsBinEntryEtag <= etag, $"Revisions bin entry for '{lowerId}' etag candidate ({etag}) cannot meet a bigger etag ({revisionsBinEntryEtag}).");
                return (flags & DocumentFlags.DeleteRevision) == DocumentFlags.DeleteRevision && revisionsBinEntryEtag >= etag;
            }
        }

        public Document GetRevision(DocumentsOperationContext context, string changeVector)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);

            using (BuildRevisionKey(context, changeVector, out RevisionKey revisionKey, strict: false))
            {
                if (TryReadRevision(table, in revisionKey, out TableValueReader tvr) == false)
                    return null;
                return TableValueToRevision(context, ref tvr);
            }
        }

        public (int ActualSize, int AllocatedSize, bool IsCompressed)? GetRevisionMetrics(DocumentsOperationContext context, string changeVector)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);

            using (BuildRevisionKey(context, changeVector, out RevisionKey revisionKey, strict: false))
            {
                if (TryReadRevision(table, in revisionKey, out TableValueReader tvr) == false)
                    return null;

                return GetMetrics(table, tvr);
            }
        }

        public IEnumerable<Document> GetRevisionsFrom(DocumentsOperationContext context, long etag, long take, DocumentFields fields = DocumentFields.All, EventHandler<InvalidOperationException> onCorruptedDataHandler = null)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction, onCorruptedDataHandler);

            foreach (var tvr in table.SeekForwardFrom(RevisionsSchema.FixedSizeIndexes[AllRevisionsEtagsSlice], etag, 0))
            {
                if (take-- <= 0)
                    yield break;

                var document = TableValueToRevision(context, ref tvr.Reader, fields);
                yield return document;
            }
        }

        public IEnumerable<Document> GetRevisionsFrom(DocumentsOperationContext context, string collection, long etag, long take, DocumentFields fields = DocumentFields.All)
        {
            var collectionName = _documentsStorage.GetCollection(collection, throwIfDoesNotExist: false);
            if (collectionName == null)
                yield break;

            var tableName = collectionName.GetTableName(CollectionTableType.Revisions);
            var table = context.Transaction.InnerTransaction.OpenTable(RevisionsSchema, tableName);
            if (table == null)
                yield break;

            foreach (var tvr in table.SeekForwardFrom(RevisionsSchema.FixedSizeIndexes[CollectionRevisionsEtagsSlice], etag, 0))
            {
                if (take-- <= 0)
                    yield break;

                var document = TableValueToRevision(context, ref tvr.Reader, fields);
                yield return document;
            }
        }

        public long GetLastRevisionEtag(DocumentsOperationContext context, string collection)
        {
            Table.TableValueHolder result = null;
            if (LastRevision(context, collection, ref result) == false)
                return 0;

            return TableValueToEtag((int)RevisionsTable.Etag, ref result.Reader);
        }

        private bool LastRevision(DocumentsOperationContext context, string collection, ref Table.TableValueHolder result)
        {
            var collectionName = _documentsStorage.GetCollection(collection, throwIfDoesNotExist: false);
            if (collectionName == null)
                return false;

            var tableName = collectionName.GetTableName(CollectionTableType.Revisions);
            var table = context.Transaction.InnerTransaction.OpenTable(RevisionsSchema, tableName);
            // ReSharper disable once UseNullPropagation
            if (table == null)
                return false;

            result = table.ReadLast(RevisionsSchema.FixedSizeIndexes[CollectionRevisionsEtagsSlice]);
            if (result == null)
                return false;

            return true;
        }

        public IEnumerable<(Document Previous, Document Current)> GetCurrentAndPreviousRevisionsForSubscriptionsFrom(
            DocumentsOperationContext context,
            long etag,
            long start,
            long take)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);

            var iterator = table.SeekForwardFrom(RevisionsSchema.FixedSizeIndexes[AllRevisionsEtagsSlice], etag, start);

            return GetCurrentAndPreviousRevisionsFrom(context, iterator, table, take);
        }

        public IEnumerable<(Document Previous, Document Current)> GetCurrentAndPreviousRevisionsForSubscriptionsFrom(
            DocumentsOperationContext context,
            CollectionName collectionName,
            long etag,
            long take)
        {
            var tableName = collectionName.GetTableName(CollectionTableType.Revisions);
            var table = context.Transaction.InnerTransaction.OpenTable(RevisionsSchema, tableName);

            var iterator = table?.SeekForwardFrom(RevisionsSchema.FixedSizeIndexes[CollectionRevisionsEtagsSlice], etag, 0);

            return GetCurrentAndPreviousRevisionsFrom(context, iterator, table, take);
        }

        private IEnumerable<(Document Previous, Document Current)> GetCurrentAndPreviousRevisionsFrom(
            DocumentsOperationContext context,
            IEnumerable<Table.TableValueHolder> iterator,
            Table table,
            long take)
        {
            if (table == null)
                yield break;

            if (iterator == null)
                yield break;

            var docsSchemaIndex = _documentsStorage.RevisionsStorage.RevisionsSchema.Indexes[IdAndEtagSlice];

            foreach (var tvr in iterator)
            {
                if (take-- <= 0)
                    break;
                var current = TableValueToRevision(context, ref tvr.Reader);

                using (docsSchemaIndex.GetValue(context.Allocator, ref tvr.Reader, out var idAndEtag))
                using (Slice.External(context.Allocator, idAndEtag, idAndEtag.Size - sizeof(long), out var prefix))
                {
                    bool hasPrevious = false;
                    foreach (var prevTvr in table.SeekBackwardFrom(docsSchemaIndex, prefix, idAndEtag, 1))
                    {
                        var previous = TableValueToRevision(context, ref prevTvr.Result.Reader);

                        yield return (previous, current);
                        hasPrevious = true;
                        break;
                    }
                    if (hasPrevious)
                        continue;
                }

                yield return (null, current);
            }
        }

        internal static unsafe Document TableValueToRevision(DocumentsOperationContext context, ref TableValueReader tvr, DocumentFields fields = DocumentFields.All)
        {
            if (fields == DocumentFields.All)
            {
                return new Document(context, tvr.Id)
                {
                    StorageId = tvr.Id,
                    LowerId = TableValueToString(context, (int)RevisionsTable.LowerId, ref tvr),
                    Id = TableValueToId(context, (int)RevisionsTable.Id, ref tvr),
                    Etag = TableValueToEtag((int)RevisionsTable.Etag, ref tvr),
                    LastModified = TableValueToDateTime((int)RevisionsTable.LastModified, ref tvr),
                    Flags = TableValueToFlags((int)RevisionsTable.Flags, ref tvr),
                    TransactionMarker = TableValueToShort((int)RevisionsTable.TransactionMarker, nameof(RevisionsTable.TransactionMarker), ref tvr),
                    ChangeVector = ReadChangeVectorFromTvr(context, ref tvr),
                    Data = new BlittableJsonReaderObject(tvr.Read((int)RevisionsTable.Document, out var size), size, context)
                };
            }

            return ParseRevisionPartial(context, ref tvr, fields);
        }

        private static unsafe Document ParseRevisionPartial(DocumentsOperationContext context, ref TableValueReader tvr, DocumentFields fields)
        {
            var result = new Document(context, tvr.Id);

            if (fields.Contain(DocumentFields.LowerId))
                result.LowerId = TableValueToString(context, (int)RevisionsTable.LowerId, ref tvr);

            if (fields.Contain(DocumentFields.Id))
                result.Id = TableValueToId(context, (int)RevisionsTable.Id, ref tvr);

            if (fields.Contain(DocumentFields.Data))
                result.Data = new BlittableJsonReaderObject(tvr.Read((int)RevisionsTable.Document, out var size), size, context);

            if (fields.Contain(DocumentFields.ChangeVector))
                result.ChangeVector = ReadChangeVectorFromTvr(context, ref tvr);

            result.Etag = TableValueToEtag((int)RevisionsTable.Etag, ref tvr);
            result.LastModified = TableValueToDateTime((int)RevisionsTable.LastModified, ref tvr);
            result.Flags = TableValueToFlags((int)RevisionsTable.Flags, ref tvr);
            result.StorageId = tvr.Id;
            result.TransactionMarker = TableValueToShort((int)RevisionsTable.TransactionMarker, nameof(RevisionsTable.TransactionMarker), ref tvr);

            return result;
        }

        private unsafe ByteStringContext.ExternalScope GetResolvedSlice(DocumentsOperationContext context, DateTime date, out Slice slice)
        {
            var size = sizeof(int) + sizeof(long);
            var mem = context.GetMemory(size);
            var flag = (int)DocumentFlags.Resolved;
            Memory.Copy(mem.Address, (byte*)&flag, sizeof(int));
            var ticks = Bits.SwapBytes(date.Ticks);
            Memory.Copy(mem.Address + sizeof(int), (byte*)&ticks, sizeof(long));
            return Slice.External(context.Allocator, mem.Address, size, out slice);
        }

        public IEnumerable<Document> GetResolvedDocumentsSince(DocumentsOperationContext context, DateTime since, long take = 1024)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
            using (GetResolvedSlice(context, since, out var slice))
            {
                foreach (var item in table.SeekForwardFrom(RevisionsSchema.Indexes[ResolvedFlagByEtagSlice], slice, 0))
                {
                    if (take == 0)
                    {
                        yield break;
                    }
                    take--;
                    yield return TableValueToRevision(context, ref item.Result.Reader);
                }
            }
        }

        public long GetNumberOfRevisionDocuments(DocumentsOperationContext context)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
            return table.GetNumberOfEntriesFor(RevisionsSchema.FixedSizeIndexes[AllRevisionsEtagsSlice]);
        }

        public long GetNumberOfRevisionsToProcess(DocumentsOperationContext context, string collection, long afterEtag, out long totalCount, Stopwatch overallDuration)
        {
            var collectionName = _documentsStorage.GetCollection(collection, throwIfDoesNotExist: false);
            if (collectionName == null || collectionName.IsHiLo)
            {
                totalCount = 0;
                return 0;
            }

            var table = context.Transaction.InnerTransaction.OpenTable(RevisionsSchema, collectionName.GetTableName(CollectionTableType.Revisions));

            if (table == null)
            {
                totalCount = 0;
                return 0;
            }

            var indexDef = RevisionsSchema.FixedSizeIndexes[CollectionRevisionsEtagsSlice];
            return table.GetNumberOfEntriesAfter(indexDef, afterEtag, out totalCount, overallDuration);
        }

        public long GetNumberOfRevisionTombstones(DocumentsOperationContext context)
        {
            var table = context.Transaction.InnerTransaction.OpenTable(_documentsStorage.TombstonesSchema, RevisionsTombstones);
            return table?.NumberOfEntries ?? 0;
        }

        public long GetNumberOfRevisionDocumentsForCollection(DocumentsOperationContext context, string collection)
        {
            var table = GetExistingTable(context.Transaction.InnerTransaction, new CollectionName(collection));
            if (table == null)
                return 0;
            return table.NumberOfEntries;
        }

        public long GetNumberOfNonDeletedRevisions(DocumentsOperationContext context)
        {
            var table = new Table(RevisionsSchema, context.Transaction.InnerTransaction);
            var index = RevisionsSchema.Indexes[DeleteRevisionEtagSlice];
            using (GetEtagAsSlice(context, NotDeletedRevisionMarker, out var nonDeletedSlice))
            {
                var tree = table.GetTree(index);
                if (tree == null)
                    return 0;
                var fstIndex = table.GetFixedSizeTree(tree, nonDeletedSlice, 0, index.IsGlobal);
                return fstIndex.NumberOfEntries;
            }
        }

        private Table GetExistingTable(Transaction tx, CollectionName collection)
        {
            string tableName = collection.GetTableName(CollectionTableType.Revisions);
            return tx.OpenTable(RevisionsSchema, tableName);
        }
    }
}

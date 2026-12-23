using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using Elastic.Clients.Elasticsearch.Mapping;
using Raven.Client.Documents.DataArchival;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.Vector;
using Raven.Client.Util;
using Raven.Server.Config;
using Raven.Server.Config.Categories;
using Raven.Server.Documents.Indexes.Auto;
using Raven.Server.Documents.Indexes.Static;
using Raven.Server.Exceptions;
using Raven.Server.Indexing;
using Raven.Server.Logging;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Context;
using Sparrow;
using Sparrow.Binary;
using Sparrow.Json;
using Sparrow.Logging;
using Sparrow.Server;
using Sparrow.Server.Logging;
using Voron;
using Voron.Data.BTrees;
using Voron.Data.Tables;
using Voron.Exceptions;
using Voron.Impl;

namespace Raven.Server.Documents.Indexes
{
    public sealed class IndexStorage
    {
        public sealed class Constants
        {
            private Constants()
            {
            }

            public const string DocumentReferencePrefix = "$";

            public const string DocumentReferenceTombstonePrefix = "%";

            public const string DocumentReferenceCollectionPrefix = "#";

            public const string CompareExchangeReferencePrefix = "!";

            public const string CompareExchangeReferenceTombstonePrefix = "^";

            public const string CompareExchangeReferenceCollectionPrefix = "@";
        }

        private readonly RavenLogger _logger;

        private readonly Index _index;

        internal readonly TransactionContextPool _contextPool;

        public DocumentDatabase DocumentDatabase { get; }

        private readonly TableSchema _errorsSchema = new TableSchema();

        private readonly Dictionary<string, CollectionName> _referencedCollections;
        
        private StorageEnvironment _environment;

        private long _lastDatabaseEtagOnIndexCreation;

        private long _lastCompareExchangeIndexOnIndexCreation;

        public const int MaxNumberOfKeptErrors = 500;

        internal bool SimulateCorruption = false;

        internal Exception SimulateIndexWriteException = null;

        public readonly DocumentReferences ReferencesForDocuments;

        public readonly CompareExchangeReferences ReferencesForCompareExchange;

        public long CreatedTimestampAsBinary;

        public IndexStorage(Index index, TransactionContextPool contextPool, DocumentDatabase database)
        {
            _index = index;
            _contextPool = contextPool;
            DocumentDatabase = database;
            _logger = RavenLogManager.Instance.GetLoggerForIndex<IndexStorage>(index);

            var referencedCollections = index.GetReferencedCollections();
            if (referencedCollections != null)
                _referencedCollections = referencedCollections
                    .SelectMany(x => x.Value)
                    .Distinct()
                    .ToDictionary(x => x.Name, x => x, StringComparer.OrdinalIgnoreCase);

            ReferencesForDocuments = new DocumentReferences();
            ReferencesForCompareExchange = new CompareExchangeReferences();
        }

        public void Initialize(DocumentDatabase documentDatabase, StorageEnvironment environment)
        {
            _environment = environment;

            CreateSchema(documentDatabase);
        }

        private unsafe void CreateSchema(DocumentDatabase documentDatabase)
        {
            _errorsSchema.DefineIndex(new TableSchema.IndexDef
            {
                StartIndex = 0,
                // there is just a single instance of this table
                // but we need it to be local so we'll be able to compact it
                IsGlobal = false,
                Name = IndexSchema.ErrorTimestampsSlice
            });

            using (_contextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (var tx = context.OpenWriteTransaction())
            {
                _errorsSchema.Create(tx.InnerTransaction, "Errors", 16);

                var typeInt = (int)_index.Type;

                var statsTree = tx.InnerTransaction.CreateTree(IndexSchema.StatsTree);
                using (Slice.External(context.Allocator, (byte*)&typeInt, sizeof(int), out Slice tmpSlice))
                    statsTree.Add(IndexSchema.TypeSlice, tmpSlice);

                var sourceTypeInt = (int)_index.SourceType;
                using (Slice.External(context.Allocator, (byte*)&sourceTypeInt, sizeof(int), out Slice tmpSlice))
                    statsTree.Add(IndexSchema.SourceTypeSlice, tmpSlice);

                if (statsTree.TryRead(IndexSchema.CreatedTimestampSlice, out var createdTimestampReader) == false)
                {
                    var binaryDate = CreatedTimestampAsBinary = SystemTime.UtcNow.ToBinary();
                    using (Slice.External(context.Allocator, (byte*)&binaryDate, sizeof(long), out Slice tmpSlice))
                        statsTree.Add(IndexSchema.CreatedTimestampSlice, tmpSlice);
                }
                else
                {
                    CreatedTimestampAsBinary = createdTimestampReader.ReadLittleEndianInt64();
                }

                using (Slice.From(context.Allocator, documentDatabase.DbBase64Id, out var dbId))
                    statsTree.Add(IndexSchema.DatabaseIdSlice, dbId);

                tx.InnerTransaction.CreateTree(IndexSchema.EtagsTree);
                tx.InnerTransaction.CreateTree(IndexSchema.EtagsTombstoneTree);
                tx.InnerTransaction.CreateTree(IndexSchema.EtagsTimeSeriesDeletedRangeTree);
                tx.InnerTransaction.CreateTree(IndexSchema.References);
                tx.InnerTransaction.CreateTree(IndexSchema.ReferencesForCompareExchange);

                InitializeLastEtagsOnIndexCreation(context);

                _index.Definition.Persist(context, _environment.Options);

                PersistConfiguration();

                tx.Commit();

                void PersistConfiguration()
                {
                    var configurationTree = tx.InnerTransaction.CreateTree(IndexSchema.ConfigurationTree);
                    PersistSearchEngine(configurationTree);
                    AssertAndPersistAnalyzer(configurationTree, RavenConfiguration.GetKey(x => x.Indexing.DefaultAnalyzer), _index.Configuration.DefaultAnalyzer, Raven.Client.Constants.Documents.Indexing.Analyzers.Default);
                    AssertAndPersistAnalyzer(configurationTree, RavenConfiguration.GetKey(x => x.Indexing.DefaultExactAnalyzer), _index.Configuration.DefaultExactAnalyzer, Raven.Client.Constants.Documents.Indexing.Analyzers.DefaultExact);
                    AssertAndPersistAnalyzer(configurationTree, RavenConfiguration.GetKey(x => x.Indexing.DefaultSearchAnalyzer), _index.Configuration.DefaultSearchAnalyzer, Raven.Client.Constants.Documents.Indexing.Analyzers.DefaultSearch);
                    PersistArchivedDataProcessingBehavior(configurationTree, _index.GetDefaultArchivedDataProcessingBehavior());
                    PersistCoraxComplexFieldIndexingBehavior(configurationTree);
                }

                void AssertAndPersistAnalyzer(Tree configurationTree, string configurationKey, string expectedAnalyzer, string defaultAnalyzer)
                {
                    string persistedConfigurationValue = null;
                    if (configurationTree.TryRead(configurationKey, out var analyzerReader))
                        persistedConfigurationValue = analyzerReader.ToStringValue();
                    else if (_index.Definition.Version < IndexDefinitionBaseServerSide.IndexVersion.Analyzers)
                        persistedConfigurationValue = defaultAnalyzer;

                    if (persistedConfigurationValue != null)
                    {
                        if (persistedConfigurationValue != expectedAnalyzer)
                            throw new InvalidOperationException($"Invalid analyzer. The index '{_index.Name}' was created with analyzer '{persistedConfigurationValue}' for '{configurationKey}' configuration, but current one is '{expectedAnalyzer}'. Please reset the index.");

                        return;
                    }

                    configurationTree.Add(configurationKey, expectedAnalyzer);
                }

                void PersistSearchEngine(Tree configurationTree)
                {
                    string configurationKey = nameof(SearchEngineType);
                    string configurationName = _index.Type.IsAuto() ? RavenConfiguration.GetKey(x => x.Indexing.AutoIndexingEngineType) : RavenConfiguration.GetKey(x => x.Indexing.StaticIndexingEngineType);

                    SearchEngineType defaultEngineType = IndexSearchEngineHelper.GetSearchEngineType(_index);

                    if (defaultEngineType == SearchEngineType.None)
                        throw new InvalidDataException($"Default search engine is {SearchEngineType.None}. Please set {configurationName}.");
                    if (configurationTree.TryRead(configurationKey, out var existingSearchEngineReader) == false)
                    {
                        SearchEngineType type;

                        if (_index.Definition.Version < IndexDefinitionBaseServerSide.IndexVersion.EngineTypeStored)
                            type = SearchEngineType.Lucene;
                        else
                            type = defaultEngineType;

                        configurationTree.Add(configurationKey, type.ToString());
                    }
                    else
                    {
                        if (Enum.TryParse(existingSearchEngineReader.ToStringValue(), out SearchEngineType persistedSearchEngineType) == false)
                        {
                            throw new InvalidDataException($"Invalid search engine for {_index.Name}  was saved previously or it's corrupted. Please reset the index.");
                        }
                    }
                }

                void PersistArchivedDataProcessingBehavior(Tree configurationTree, ArchivedDataProcessingBehavior defaultBehavior)
                {
                    const string configurationKey = nameof(ArchivedDataProcessingBehavior);

                    if (_index.Definition.ArchivedDataProcessingBehavior != null)
                        configurationTree.Add(configurationKey, _index.Definition.ArchivedDataProcessingBehavior.ToString());
                    else
                    {
                        if (configurationTree.TryRead(configurationKey, out _) )
                            return; // do not overwrite default value if it exists already
                        
                        configurationTree.Add(configurationKey, defaultBehavior.ToString());
                    }
                }

                void PersistCoraxComplexFieldIndexingBehavior(Tree configurationTree)
                {
                    const string configurationKey = nameof(IndexingConfiguration.CoraxComplexFieldIndexingBehavior);

                    var configuredBehavior = IndexingConfiguration.CoraxComplexFieldIndexingBehavior.None;

                    if (_index.Definition.Version >= IndexDefinitionBaseServerSide.IndexVersion.CoraxComplexFieldIndexingBehavior)
                        configuredBehavior = _index.Configuration.CoraxStaticIndexComplexFieldIndexingBehavior;

                    if (configurationTree.TryRead(configurationKey, out var configuredBehaviorReader))
                    {
                        var behaviorStringValue = configuredBehaviorReader.ToStringValue();

                        if (Enum.TryParse(behaviorStringValue, out IndexingConfiguration.CoraxComplexFieldIndexingBehavior _) == false)
                        {
                            throw new InvalidDataException($"Invalid indexing complex field behavior in '{_index.Name}' Corax index. Got value: '{behaviorStringValue}'");
                        }
                    }
                    else
                    {
                        configurationTree.Add(configurationKey, configuredBehavior.ToString());
                    }
                }
            }
        }

        private void InitializeLastEtagsOnIndexCreation(TransactionOperationContext indexContext)
        {
            const string lastEtagKey = "LastEtag";
            const string lastCompareExchangeIndexKey = "LastCompareExchangeIndex";

            if (_environment.IsNew == false)
            {
                var tree = indexContext.Transaction.InnerTransaction.ReadTree(IndexSchema.LastDocumentEtagOnIndexCreationTree);
                _lastDatabaseEtagOnIndexCreation = tree != null && tree.TryRead(lastEtagKey, out var lastEtagReader) ? lastEtagReader.ReadLittleEndianInt64() : 0;
                _lastCompareExchangeIndexOnIndexCreation = tree != null && tree.TryRead(lastCompareExchangeIndexKey, out var lastCompareExchangeIndexReader) ? lastCompareExchangeIndexReader.ReadLittleEndianInt64() : 0;
                return;
            }

            // the map step loads every document and compare exchange value that exists at this point,
            // so the references workers don't need to handle them
            using (var queryContext = QueryOperationContext.Allocate(DocumentDatabase, needsServerContext: true))
            using (queryContext.OpenReadTransaction())
            using (Slice.From(indexContext.Allocator, lastEtagKey, out var lastEtagSlice))
            using (Slice.From(indexContext.Allocator, lastCompareExchangeIndexKey, out var lastCompareExchangeIndexSlice))
            {
                _lastDatabaseEtagOnIndexCreation = DocumentDatabase.DocumentsStorage.ReadLastEtag(queryContext.Documents.Transaction.InnerTransaction);
                _lastCompareExchangeIndexOnIndexCreation = DocumentDatabase.CompareExchangeStorage.GetLastCompareExchangeIndex(queryContext.Server);

                var tree = indexContext.Transaction.InnerTransaction.CreateTree(IndexSchema.LastDocumentEtagOnIndexCreationTree);
                tree.Add(lastEtagSlice, _lastDatabaseEtagOnIndexCreation);
                tree.Add(lastCompareExchangeIndexSlice, _lastCompareExchangeIndexOnIndexCreation);
            }
        }

        public long LastDatabaseEtagOnIndexCreation => _lastDatabaseEtagOnIndexCreation;

        public bool LowerThanLastDatabaseEtagOnIndexCreation(long currentEtag)
        {
            return _lastDatabaseEtagOnIndexCreation >= currentEtag;
        }

        public bool LowerThanLastCompareExchangeIndexOnIndexCreation(long currentIndex)
        {
            return _lastCompareExchangeIndexOnIndexCreation >= currentIndex;
        }

        public void WriteDefinition(IndexDefinitionBaseServerSide indexDefinition, TimeSpan? timeout = null)
        {
            using (_contextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (var tx = context.OpenWriteTransaction(timeout))
            {
                indexDefinition.Persist(context, _environment.Options);

                tx.Commit();
            }
        }

        public unsafe void WriteState(IndexState state)
        {
            using (_contextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (var tx = context.OpenWriteTransaction())
            {
                var statsTree = tx.InnerTransaction.ReadTree(IndexSchema.StatsTree);
                var stateInt = (int)state;
                using (Slice.External(context.Allocator, (byte*)&stateInt, sizeof(int), out Slice stateSlice))
                    statsTree.Add(IndexSchema.StateSlice, stateSlice);

                tx.Commit();
            }
        }

        public IndexState ReadState(RavenTransaction tx)
        {
            var statsTree = tx.InnerTransaction.ReadTree(IndexSchema.StatsTree);
            if (statsTree.TryRead(IndexSchema.StateSlice, out var stateReader) == false)
                return IndexState.Normal;

            return (IndexState)stateReader.ReadLittleEndianInt32();
        }

        public void DeleteErrors()
        {
            using (_contextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (var tx = context.OpenWriteTransaction())
            {
                var table = tx.InnerTransaction.OpenTable(_errorsSchema, "Errors");

                table.DeleteForwardFrom(_errorsSchema.Indexes[IndexSchema.ErrorTimestampsSlice], Slices.BeforeAllKeys, startsWith: false, numberOfEntriesToDelete: long.MaxValue);

                tx.Commit();
            }
        }

        public unsafe List<IndexingError> ReadErrors(int start, int pageSize)
        {
            var errors = new List<IndexingError>();

            using (_contextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (var tx = context.OpenReadTransaction())
            {
                var table = tx.InnerTransaction.OpenTable(_errorsSchema, "Errors");

                foreach (var tvr in table.SeekForwardFrom(_errorsSchema.Indexes[IndexSchema.ErrorTimestampsSlice], Slices.BeforeAllKeys, start))
                {
                    if (pageSize-- <= 0)
                        break;

                    var error = new IndexingError();

                    var ptr = tvr.Result.Reader.Read(0, out int size);
                    error.Timestamp = new DateTime(Bits.SwapBytes(*(long*)ptr), DateTimeKind.Utc);

                    ptr = tvr.Result.Reader.Read(1, out size);
                    if (size != 0)
                        error.Document = context.AllocateStringValue(null, ptr, size);

                    ptr = tvr.Result.Reader.Read(2, out size);
                    error.Action = context.AllocateStringValue(null, ptr, size);

                    ptr = tvr.Result.Reader.Read(3, out size);
                    error.Error = context.AllocateStringValue(null, ptr, size);

                    errors.Add(error);
                }
            }

            return errors;
        }

        public long ReadErrorsCount()
        {
            using (_contextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (var tx = context.OpenReadTransaction())
            {
                var table = tx.InnerTransaction.OpenTable(_errorsSchema, "Errors");
                return table.NumberOfEntries;
            }
        }

        public unsafe DateTime? ReadLastIndexingErrorTime()
        {
            using (_contextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (var tx = context.OpenReadTransaction())
            {
                var table = tx.InnerTransaction.OpenTable(_errorsSchema, "Errors");

                using (var it = table.GetTree(_errorsSchema.Indexes[IndexSchema.ErrorTimestampsSlice]).Iterate(false))
                {
                    if (it.Seek(Slices.AfterAllKeys) == false)
                        return null;

                    var ptr = it.CurrentKey.Content.Ptr;

                    return new DateTime(Bits.SwapBytes(*(long*)ptr), DateTimeKind.Utc);
                }
            }
        }
        
        public TimeSpan? ReadElapsedTimeFromLastQuery(RavenTransaction tx)
        {
            var statsTree = tx.InnerTransaction.ReadTree(IndexSchema.StatsTree);

            if (statsTree.TryRead(IndexSchema.ElapsedSinceQueriedSlice, out var elapsedReader) == false)
                return null;

            return new TimeSpan(ticks: elapsedReader.ReadLittleEndianInt64());
        }

        public void WriteElapsedSinceQueried(TimeSpan value)
        {
            using (_contextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (var tx = context.OpenWriteTransaction())
            {
                tx.InnerTransaction.LowLevelTransaction.DisableLastWorkTimeUpdate();
                var statsTree = tx.InnerTransaction.ReadTree(IndexSchema.StatsTree);
                WriteElapsedSinceQueriedToStatsTree(context.Allocator, value, statsTree);
                tx.Commit();
            }
        }

        private static unsafe void WriteElapsedSinceQueriedToStatsTree(ByteStringContext context, TimeSpan value, Tree statsTree)
        {
            var timeElapsedFromLastQuery = value.Ticks;
            using (Slice.External(context, (byte*)&timeElapsedFromLastQuery, sizeof(long), out Slice timeElapsedFromLastQuerySlice))
                statsTree.Add(IndexSchema.ElapsedSinceQueriedSlice, timeElapsedFromLastQuerySlice);
        }
        
        public DateTime? ReadLastIndexingTime(RavenTransaction tx)
        {
            var statsTree = tx.InnerTransaction.ReadTree(IndexSchema.StatsTree);

            if (statsTree.TryRead(IndexSchema.LastIndexingTimeSlice, out var lastIndexingReader) == false)
                return null;

            return DateTime.FromBinary(lastIndexingReader.ReadLittleEndianInt64());
        }

        public bool IsIndexInvalid(RavenTransaction tx)
        {
            var statsTree = tx.InnerTransaction.ReadTree(IndexSchema.StatsTree);

            long mapAttempts = 0;
            if (statsTree.TryRead(IndexSchema.MapAttemptsSlice, out var mapAttemptsReader))
                mapAttempts = mapAttemptsReader.ReadLittleEndianInt64();

            long mapErrors = 0;
            if (statsTree.TryRead(IndexSchema.MapErrorsSlice, out var mapErrorsReader))
                mapErrors = mapErrorsReader.ReadLittleEndianInt64();

            long? reduceAttempts = null, reduceErrors = null;

            if (_index.Type.IsMapReduce())
            {
                if (statsTree.TryRead(IndexSchema.ReduceAttemptsSlice, out var reduceAttemptsReader))
                    reduceAttempts = reduceAttemptsReader.ReadLittleEndianInt64();
                else
                    reduceAttempts = 0;

                if (statsTree.TryRead(IndexSchema.ReduceErrorsSlice, out var reduceErrorsReader))
                    reduceErrors = reduceErrorsReader.ReadLittleEndianInt64();
                else
                    reduceErrors = 0;
            }

            long mapReferenceAttempts = 0, mapReferenceErrors = 0;
            if (_index.GetReferencedCollections()?.Count > 0)
            {
                if (statsTree.TryRead(IndexSchema.MapReferencedAttemptsSlice, out var mapReferenceAttemptsReader))
                    mapReferenceAttempts = mapReferenceAttemptsReader.ReadLittleEndianInt64();

                if (statsTree.TryRead(IndexSchema.MapReferenceErrorsSlice, out var mapReferenceErrorsReader))
                    mapReferenceErrors = mapReferenceErrorsReader.ReadLittleEndianInt64();
            }

            return IndexFailureInformation.CheckIndexInvalid(mapAttempts, mapErrors,
                mapReferenceAttempts, mapReferenceErrors, reduceAttempts, reduceErrors, false);
        }

        public IndexStats ReadStats(RavenTransaction tx)
        {
            var statsTree = tx.InnerTransaction.ReadTree(IndexSchema.StatsTree);
            var table = tx.InnerTransaction.OpenTable(_errorsSchema, "Errors");

            var stats = new IndexStats
            {
                CreatedTimestamp = DateTime.FromBinary(CreatedTimestampAsBinary),
                ErrorsCount = (int)(table?.NumberOfEntries ?? 0)
            };

            stats.Collections = new Dictionary<string, IndexStats.CollectionStats>();
            foreach (var collection in _index.Definition.Collections)
            {
                stats.Collections[collection] = new IndexStats.CollectionStats
                {
                    LastProcessedDocumentEtag = ReadLastIndexedEtag(tx, collection),
                    LastProcessedTombstoneEtag = ReadLastProcessedTombstoneEtag(tx, collection)
                };
            }

            long? entriesCount = null;
            if (statsTree.TryRead(IndexSchema.EntriesCount, out var entriesCountReader))
            {
                var entriesCountSize = entriesCountReader.Length;
                //backward compatibility https://github.com/ravendb/ravendb/commit/5c53b01ee2b4fad8f3ef410f3e4976144d72c023
                entriesCount = entriesCountSize == sizeof(long)
                    ? entriesCountReader.ReadLittleEndianInt64()
                    : entriesCountReader.ReadLittleEndianInt32();
            }

            if (entriesCount != null)
                stats.EntriesCount = entriesCount.Value;
            else
            {
                using (var reader = _index.IndexPersistence.OpenIndexReader(tx.InnerTransaction))
                {
                    stats.EntriesCount = reader.EntriesCount();
                }
            }
            
            if (statsTree.TryRead(IndexSchema.LastIndexingTimeSlice, out var lastIndexingTime))
            {
                stats.LastIndexingTime = DateTime.FromBinary(lastIndexingTime.ReadLittleEndianInt64());
                stats.MapAttempts = statsTree.ReadInt32OrDefault(IndexSchema.MapAttemptsSlice);
                stats.MapErrors = statsTree.ReadInt32OrDefault(IndexSchema.MapErrorsSlice);
                stats.MapSuccesses = statsTree.ReadInt32OrDefault(IndexSchema.MapSuccessesSlice);
                stats.MaxNumberOfOutputsPerDocument = statsTree.ReadInt32OrDefault(IndexSchema.MaxNumberOfOutputsPerDocument);

                if (_index.Type.IsMapReduce())
                {
                    stats.ReduceAttempts = statsTree.ReadInt64OrDefault(IndexSchema.ReduceAttemptsSlice);
                    stats.ReduceSuccesses = statsTree.ReadInt64OrDefault(IndexSchema.ReduceSuccessesSlice);
                    stats.ReduceErrors = statsTree.ReadInt64OrDefault(IndexSchema.ReduceErrorsSlice);
                }

                if (_index.GetReferencedCollections()?.Count > 0)
                {
                    stats.MapReferenceAttempts = statsTree.ReadInt32OrDefault(IndexSchema.MapReferencedAttemptsSlice);
                    stats.MapReferenceSuccesses = statsTree.ReadInt32OrDefault(IndexSchema.MapReferenceSuccessesSlice);
                    stats.MapReferenceErrors = statsTree.ReadInt32OrDefault(IndexSchema.MapReferenceErrorsSlice);
                }
            }

            return stats;
        }

        public int ReadMaxNumberOfOutputsPerDocument(RavenTransaction tx)
        {
            var statsTree = tx.InnerTransaction.ReadTree(IndexSchema.StatsTree);

            if (statsTree.TryRead(IndexSchema.LastIndexingTimeSlice, out _))
            {
                return statsTree.ReadInt32OrDefault(IndexSchema.MaxNumberOfOutputsPerDocument);
            }

            return 0;
        }
        
        public ArchivedDataProcessingBehavior ReadArchivedDataProcessingBehavior(RavenTransaction tx)
        {
            var configurationTree = tx.InnerTransaction.ReadTree(IndexSchema.ConfigurationTree);
            if (configurationTree == null)
            {
                throw new InvalidOperationException($"Index does not contain {nameof(IndexSchema.ConfigurationTree)}' tree.");
            }

            if (configurationTree.TryRead(IndexSchema.ArchivedDataProcessingBehaviorSlice, out var reader) == false)
            {
                throw new InvalidOperationException($"Index does not contain {nameof(IndexSchema.ArchivedDataProcessingBehaviorSlice)}' tree.");
            }

            if (Enum.TryParse(reader.ToStringValue(), out ArchivedDataProcessingBehavior persistedArchivedDataProcessingBehavior) == false)
            {
                throw new InvalidOperationException($"Index does not contain valid {nameof(ArchivedDataProcessingBehavior)} property. It contains: {reader.ToStringValue()}.");
            }
            
            return persistedArchivedDataProcessingBehavior;
        }

        public IndexingConfiguration.CoraxComplexFieldIndexingBehavior ReadCoraxComplexFieldIndexingBehavior(RavenTransaction tx)
        {
            var configurationTree = tx.InnerTransaction.ReadTree(IndexSchema.ConfigurationTree);
            if (configurationTree == null)
            {
                throw new InvalidOperationException($"Index does not contain {nameof(IndexSchema.ConfigurationTree)}' tree.");
            }

            if (configurationTree.TryRead(IndexSchema.CoraxComplexFieldIndexingBehavior, out var reader) == false)
            {
                throw new InvalidOperationException($"Index does not contain {nameof(IndexSchema.CoraxComplexFieldIndexingBehavior)}' key.");
            }

            if (Enum.TryParse(reader.ToStringValue(), out IndexingConfiguration.CoraxComplexFieldIndexingBehavior persistedCoraxStaticIndexComplexFieldIndexingBehavior) == false)
            {
                throw new InvalidDataException($"Invalid indexing complex field behavior in '{_index.Name}' Corax index. It has: {reader.ToStringValue()} defined.");
            }

            return persistedCoraxStaticIndexComplexFieldIndexingBehavior;
        }

        public sealed class DocumentReferences : ReferencesBase
        {
            public DocumentReferences()
                : base(IndexSchema.ReferencesSlice, Constants.DocumentReferencePrefix, Constants.DocumentReferenceTombstonePrefix, Constants.DocumentReferenceCollectionPrefix, ReferencesType.Documents)
            {
            }
        }

        public sealed class CompareExchangeReferences : ReferencesBase
        {
            public static CollectionName CompareExchange = new CollectionName(nameof(CompareExchange));

            public CompareExchangeReferences()
                : base(IndexSchema.ReferencesForCompareExchangeSlice, Constants.CompareExchangeReferencePrefix, Constants.CompareExchangeReferenceTombstonePrefix, Constants.CompareExchangeReferenceCollectionPrefix, ReferencesType.CompareExchange)
            {
            }
        }

        public abstract class ReferencesBase
        {
            private readonly Slice _referenceTreeName;
            private readonly string _referencePrefix;
            private readonly string _referenceTombstonePrefix;
            private readonly string _referenceCollectionPrefix;
            private readonly ReferencesType _type;
            private readonly ConcurrentDictionary<string, string> _collectionTreeNames = new();

            // used only under the write transaction of the index, which is exclusive
            private List<Slice> _referenceKeysToRemove = new();
            private const int MaxRetainedReferenceKeys = 1024;

            public enum ReferencesType
            {
                Documents,
                CompareExchange
            }

            protected ReferencesBase(Slice referencesTreeName, string referencePrefix, string referenceTombstonePrefix, string referenceCollectionPrefix, ReferencesType type)
            {
                _referenceTreeName = referencesTreeName;
                _referencePrefix = referencePrefix ?? throw new ArgumentNullException(nameof(referencePrefix));
                _referenceTombstonePrefix = referenceTombstonePrefix ?? throw new ArgumentNullException(nameof(referenceTombstonePrefix));
                _referenceCollectionPrefix = referenceCollectionPrefix ?? throw new ArgumentNullException(nameof(referenceCollectionPrefix));
                _type = type;
            }

            public long ReadLastProcessedReferenceEtag(Transaction tx, string collection, CollectionName referencedCollection)
            {
                if (tx.IsWriteTransaction == false && tx.LowLevelTransaction.ImmutableExternalState is IndexTransactionCache cache)
                {
                    switch (_type)
                    {
                        case ReferencesType.Documents:
                            IndexTransactionCache.ReferenceCollectionEtags documentEtags = default;
                            if (cache.Collections.TryGetValue(collection, out var val) &&
                                val.LastReferencedEtags?.TryGetValue(referencedCollection.Name, out documentEtags) == true)
                            {
                                return documentEtags.LastEtag;
                            }
                            break;

                        case ReferencesType.CompareExchange:
                            if (cache.Collections.TryGetValue(collection, out var compareExchangeEtags) &&
                                compareExchangeEtags.LastReferencedEtagsForCompareExchange != null)
                            {
                                return compareExchangeEtags.LastReferencedEtagsForCompareExchange.LastEtag;
                            }
                            break;
                    }
                }

                var tree = tx.ReadTree(_referencePrefix + collection);

                if (tree == null || tree.TryRead(referencedCollection.Name, out var reader) == false)
                    return 0;

                return reader.ReadLittleEndianInt64();
            }

            public unsafe void WriteLastReferenceEtag(RavenTransaction tx, string collection, CollectionName referencedCollection, long etag)
            {
                var tree = tx.InnerTransaction.CreateTree(_referencePrefix + collection);
                using (Slice.From(tx.InnerTransaction.Allocator, referencedCollection.Name, ByteStringType.Immutable, out Slice collectionSlice))
                using (Slice.External(tx.InnerTransaction.Allocator, (byte*)&etag, sizeof(long), out Slice etagSlice))
                {
                    tree.Add(collectionSlice, etagSlice);
                }
            }

            public long ReadLastProcessedReferenceTombstoneEtag(Transaction tx, string collection, CollectionName referencedCollection)
            {
                if (tx.IsWriteTransaction == false && tx.LowLevelTransaction.ImmutableExternalState is IndexTransactionCache cache)
                {
                    switch (_type)
                    {
                        case ReferencesType.Documents:
                            IndexTransactionCache.ReferenceCollectionEtags documentEtags = default;
                            if (cache.Collections.TryGetValue(collection, out var val) &&
                                val.LastReferencedEtags?.TryGetValue(referencedCollection.Name, out documentEtags) == true)
                            {
                                return documentEtags.LastProcessedTombstoneEtag;
                            }
                            break;

                        case ReferencesType.CompareExchange:
                            if (cache.Collections.TryGetValue(collection, out var compareExchangeEtags) &&
                                compareExchangeEtags.LastReferencedEtagsForCompareExchange != null)
                            {
                                return compareExchangeEtags.LastReferencedEtagsForCompareExchange.LastProcessedTombstoneEtag;
                            }
                            break;
                    }
                }

                var tree = tx.ReadTree(_referenceTombstonePrefix + collection);

                if (tree == null || tree.TryRead(referencedCollection.Name, out var reader) == false)
                    return 0;

                return reader.ReadLittleEndianInt64();
            }

            public unsafe void WriteLastReferenceTombstoneEtag(RavenTransaction tx, string collection, CollectionName referencedCollection, long etag)
            {
                var tree = tx.InnerTransaction.CreateTree(_referenceTombstonePrefix + collection);
                using (Slice.From(tx.InnerTransaction.Allocator, referencedCollection.Name, ByteStringType.Immutable, out Slice collectionSlice))
                using (Slice.External(tx.InnerTransaction.Allocator, (byte*)&etag, sizeof(long), out Slice etagSlice))
                {
                    tree.Add(collectionSlice, etagSlice);
                }
            }

            private string GetCollectionTreeName(string collection)
            {
                return _collectionTreeNames.GetOrAdd(collection, static (name, prefix) => prefix + name, _referenceCollectionPrefix);
            }

            public IEnumerable<Slice> GetItemKeysFromCollectionThatReference(string collection, LazyStringValue referenceKey, RavenTransaction tx, string lastItemId = null)
            {
                var collectionTree = tx.InnerTransaction.ReadTree(GetCollectionTreeName(collection));
                if (collectionTree == null)
                    yield break;

                using (DocumentIdWorker.GetLower(tx.InnerTransaction.Allocator, referenceKey, out var k))
                using (var it = collectionTree.MultiRead(k))
                {
                    if (lastItemId == null)
                    {
                        if (it.Seek(Slices.BeforeAllKeys) == false)
                            yield break;
                    }
                    else
                    {
                        using (Slice.From(tx.InnerTransaction.Allocator, lastItemId, out var idSlice))
                        {
                            if (it.Seek(idSlice) == false)
                                yield break;
                        }
                    }

                    do
                    {
                        yield return it.CurrentKey;
                    } while (it.MoveNext());
                }
            }

            public void RemoveReferences(Slice key, string collection, RavenTransaction tx)
            {
                var referencesTree = tx.InnerTransaction.ReadTree(_referenceTreeName);

                if (CollectReferencesToRemove(referencesTree, key, referenceKeysToKeep: ReadOnlySpan<Slice>.Empty, tx) == false)
                    return;

                var collectionTree = tx.InnerTransaction.ReadTree(GetCollectionTreeName(collection));
                RemoveCollectedReferences(referencesTree, collectionTree, key, tx);
            }

            // referenceKeysToKeep must be sorted by SliceComparer, the order in which MultiRead returns the references of the key
            private bool CollectReferencesToRemove(Tree referencesTree, Slice key, ReadOnlySpan<Slice> referenceKeysToKeep, RavenTransaction tx)
            {
                _referenceKeysToRemove.Clear();

                using (var it = referencesTree.MultiRead(key))
                {
                    if (it.Seek(Slices.BeforeAllKeys) == false)
                        return false;

                    int keepIdx = 0;
                    do
                    {
                        var referenceKey = it.CurrentKey;

                        while (keepIdx < referenceKeysToKeep.Length && SliceComparer.CompareInline(referenceKeysToKeep[keepIdx], referenceKey) < 0)
                            keepIdx++;

                        if (keepIdx < referenceKeysToKeep.Length && SliceComparer.CompareInline(referenceKeysToKeep[keepIdx], referenceKey) == 0)
                            continue;

                        _referenceKeysToRemove.Add(referenceKey.Clone(tx.InnerTransaction.Allocator, ByteStringType.Immutable));
                    } while (it.MoveNext());
                }

                return _referenceKeysToRemove.Count > 0;
            }

            private void RemoveCollectedReferences(Tree referencesTree, Tree collectionTree, Slice key, RavenTransaction tx)
            {
                foreach (var referenceKey in _referenceKeysToRemove)
                {
                    referencesTree.MultiDelete(key, referenceKey);
                    collectionTree?.MultiDelete(referenceKey, key);
                    referenceKey.Release(tx.InnerTransaction.Allocator);
                }

                // a document with very many references must not hold a large array for the life of the index
                if (_referenceKeysToRemove.Count > MaxRetainedReferenceKeys)
                    _referenceKeysToRemove = [];
                else
                    _referenceKeysToRemove.Clear();
            }

            public void RemoveReferencesByPrefix(Slice prefixKey, string collection, RavenTransaction tx)
            {
                var referencesTree = tx.InnerTransaction.ReadTree(_referenceTreeName);

                while (true)
                {
                    using (var it = referencesTree.Iterate(false))
                    {
                        it.SetRequiredPrefix(prefixKey);

                        if (it.Seek(prefixKey) == false)
                            return;

                        var key = it.CurrentKey.Clone(tx.InnerTransaction.Allocator);

                        try
                        {
                            RemoveReferences(key, collection, tx);
                        }
                        finally
                        {
                            key.Release(tx.InnerTransaction.Allocator);
                        }
                    }
                }
            }

            public void WriteReferences(Dictionary<string, ReferenceContainer> referencesByCollection, RavenTransaction tx)
            {
                var referencesTree = tx.InnerTransaction.ReadTree(_referenceTreeName);

                foreach (var collections in referencesByCollection)
                {
                    WriteReferencesForSingleCollectionInternal(referencesTree, collections.Key, collections.Value, tx);
                }
            }

            private void WriteReferencesForSingleCollectionInternal(Tree referencesTree, string collection, ReferenceContainer references, RavenTransaction tx)
            {
                var collectionTree = tx.InnerTransaction.CreateTree(GetCollectionTreeName(collection)); // #collection
                references.PrepareForIndexing(out var inverted);

                var referencesIterator = references.GetEnumerator();
                while (referencesIterator.MoveNext())
                    referencesTree.MultiBulkAdd(referencesIterator.CurrentKey, referencesIterator.CurrentValues);

                var collectionIterator = inverted.GetEnumerator();
                while (collectionIterator.MoveNext())
                    collectionTree.MultiBulkAdd(collectionIterator.CurrentKey, collectionIterator.CurrentValues);

                referencesIterator.Reset();
                while (referencesIterator.MoveNext())
                {
                    var key = referencesIterator.CurrentKey;
                    var values = referencesIterator.CurrentValues;

                    // all the values were just added, so when the count matches there is nothing else stored for the key
                    if (referencesTree.MultiCount(key) == values.Length)
                        continue;

                    if (CollectReferencesToRemove(referencesTree, key, values, tx))
                        RemoveCollectedReferences(referencesTree, collectionTree, key, tx);
                }
            }

            public void WriteReferencesForSingleCollection(string collection, ReferenceContainer references, RavenTransaction tx)
            {
                var referencesTree = tx.InnerTransaction.ReadTree(_referenceTreeName);
                WriteReferencesForSingleCollectionInternal(referencesTree, collection, references, tx);
            }

            internal (long ReferenceTableCount, long CollectionTableCount) GetReferenceTablesCount(string collection, RavenTransaction tx)
            {
                var referencesTree = tx.InnerTransaction.ReadTree(_referenceTreeName);

                var referencesCount = referencesTree.State.Header.NumberOfEntries;

                var collectionTree = tx.InnerTransaction.ReadTree(GetCollectionTreeName(collection));

                if (collectionTree != null)
                    return (referencesCount, collectionTree.State.Header.NumberOfEntries);

                return (referencesCount, 0);
            }
        }

        public long ReadLastProcessedTombstoneEtag(RavenTransaction tx, string collection)
        {
            var txi = tx.InnerTransaction;
            if (txi.IsWriteTransaction == false)
            {
                if (txi.LowLevelTransaction.ImmutableExternalState is IndexTransactionCache cache)
                {
                    if (cache.Collections.TryGetValue(collection, out var val))
                        return val.LastProcessedTombstoneEtag;
                }
            }

            using (Slice.From(txi.Allocator, collection, out Slice collectionSlice))
            {
                return ReadLastEtag(txi, IndexSchema.EtagsTombstoneTree, collectionSlice);
            }
        }

        public long ReadLastProcessedTimeSeriesDeletedRangeEtag(RavenTransaction tx, string collection)
        {
            var txi = tx.InnerTransaction;
            if (txi.IsWriteTransaction == false)
            {
                if (txi.LowLevelTransaction.ImmutableExternalState is IndexTransactionCache cache)
                {
                    if (cache.Collections.TryGetValue(collection, out var val))
                        return val.LastProcessedTimeSeriesDeletedRangeEtag;
                }
            }

            using (Slice.From(txi.Allocator, collection, out Slice collectionSlice))
            {
                return ReadLastEtag(txi, IndexSchema.EtagsTimeSeriesDeletedRangeTree, collectionSlice);
            }
        }

        public long ReadLastIndexedEtag(RavenTransaction tx, string collection)
        {
            var txi = tx.InnerTransaction;
            if (txi.IsWriteTransaction == false)
            {
                if (txi.LowLevelTransaction.ImmutableExternalState is IndexTransactionCache cache)
                {
                    if (cache.Collections.TryGetValue(collection, out var val))
                        return val.LastIndexedEtag;
                }
            }

            using (Slice.From(txi.Allocator, collection, out Slice collectionSlice))
            {
                return ReadLastEtag(txi, IndexSchema.EtagsTree, collectionSlice);
            }
        }

        public void WriteLastTombstoneEtag(RavenTransaction tx, string collection, long etag)
        {
            using (Slice.From(tx.InnerTransaction.Allocator, collection, out Slice collectionSlice))
            {
                WriteLastEtag(tx, IndexSchema.EtagsTombstoneTree, collectionSlice, etag);
            }
        }

        public void WriteLastTimeSeriesDeletedRangeEtag(RavenTransaction tx, string collection, long etag)
        {
            using (Slice.From(tx.InnerTransaction.Allocator, collection, out Slice collectionSlice))
            {
                WriteLastEtag(tx, IndexSchema.EtagsTimeSeriesDeletedRangeTree, collectionSlice, etag);
            }
        }

        public void WriteLastIndexedEtag(RavenTransaction tx, string collection, long etag)
        {
            using (Slice.From(tx.InnerTransaction.Allocator, collection, out Slice collectionSlice))
            {
                WriteLastEtag(tx, IndexSchema.EtagsTree, collectionSlice, etag);
            }
        }

        private unsafe void WriteLastEtag(RavenTransaction tx, string tree, Slice collection, long etag)
        {
            if (SimulateCorruption)
                SimulateCorruptionError();

            if (SimulateIndexWriteException != null)
                SimulateIndexWriteError(SimulateIndexWriteException);

            if (_logger.IsDebugEnabled)
                _logger.Debug($"Writing last etag for '{_index.Name}'. Tree: {tree}. Collection: {collection}. Etag: {etag}.");

            var statsTree = tx.InnerTransaction.CreateTree(tree);
            using (Slice.External(tx.InnerTransaction.Allocator, (byte*)&etag, sizeof(long), out Slice etagSlice))
                statsTree.Add(collection, etagSlice);
        }

        private void SimulateCorruptionError()
        {
            try
            {
                throw new SimulatedVoronUnrecoverableErrorException("Simulated corruption.");
            }
            catch (Exception e)
            {
                _environment.Options.SetCatastrophicFailure(ExceptionDispatchInfo.Capture(e));
                throw;
            }
        }

        private void SimulateIndexWriteError(Exception inner)
        {
            throw new IndexWriteException(inner);
        }

        public sealed class SimulatedVoronUnrecoverableErrorException : VoronUnrecoverableErrorException
        {
            public SimulatedVoronUnrecoverableErrorException(string message) : base(message)
            {
            }
        }

        internal static long ReadLastEtag(Transaction tx, string tree, Slice collection)
        {
            var statsTree = tx.CreateTree(tree);
            return statsTree.ReadInt64OrDefault(collection, 0);
        }

        public unsafe IndexFailureInformation UpdateStats(DateTime indexingTime, TimeSpan lastQueryElapsed, IndexingRunStats stats)
        {
            if (_logger.IsDebugEnabled)
                _logger.Debug($"Updating statistics for '{_index.Name}'. Stats: {stats}.");

            using (_contextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (var tx = context.OpenWriteTransaction())
            {
                var result = new IndexFailureInformation
                {
                    Name = _index.Name
                };

                var table = tx.InnerTransaction.OpenTable(_errorsSchema, "Errors");

                var statsTree = tx.InnerTransaction.ReadTree(IndexSchema.StatsTree);

                result.MapAttempts = statsTree.Increment(IndexSchema.MapAttemptsSlice, stats.MapAttempts);
                result.MapSuccesses = statsTree.Increment(IndexSchema.MapSuccessesSlice, stats.MapSuccesses);
                result.MapErrors = statsTree.Increment(IndexSchema.MapErrorsSlice, stats.MapErrors);

                var currentMaxNumberOfOutputs = statsTree.ReadInt32OrDefault(IndexSchema.MaxNumberOfOutputsPerDocument, int.MinValue);

                using (statsTree.DirectAdd(IndexSchema.MaxNumberOfOutputsPerDocument, sizeof(int), out byte* ptr))
                {
                    *(int*)ptr = currentMaxNumberOfOutputs > stats.MaxNumberOfOutputsPerDocument
                        ? currentMaxNumberOfOutputs
                        : stats.MaxNumberOfOutputsPerDocument;
                }

                if (_index.Type.IsMapReduce())
                {
                    result.ReduceAttempts = statsTree.Increment(IndexSchema.ReduceAttemptsSlice, stats.ReduceAttempts);
                    result.ReduceSuccesses = statsTree.Increment(IndexSchema.ReduceSuccessesSlice, stats.ReduceSuccesses);
                    result.ReduceErrors = statsTree.Increment(IndexSchema.ReduceErrorsSlice, stats.ReduceErrors);
                }

                if (_index.GetReferencedCollections()?.Count > 0)
                {
                    result.MapReferenceAttempts = statsTree.Increment(IndexSchema.MapReferencedAttemptsSlice, stats.MapReferenceAttempts);
                    result.MapReferenceSuccesses = statsTree.Increment(IndexSchema.MapReferenceSuccessesSlice, stats.MapReferenceSuccesses);
                    result.MapReferenceErrors = statsTree.Increment(IndexSchema.MapReferenceErrorsSlice, stats.MapReferenceErrors);
                }

                if (stats.EntriesCount != null) // available only when tx was committed
                    statsTree.Add(IndexSchema.EntriesCount, stats.EntriesCount.Value);

                var binaryDate = indexingTime.ToBinary();
                using (Slice.External(context.Allocator, (byte*)&binaryDate, sizeof(long), out Slice binaryDateslice))
                    statsTree.Add(IndexSchema.LastIndexingTimeSlice, binaryDateslice);

                WriteElapsedSinceQueriedToStatsTree(context.Allocator, lastQueryElapsed, statsTree);

                if (stats.Errors != null)
                {
                    for (var i = Math.Max(stats.Errors.Count - MaxNumberOfKeptErrors, 0); i < stats.Errors.Count; i++)
                    {
                        var error = stats.Errors[i];
                        var ticksBigEndian = Bits.SwapBytes(error.Timestamp.Ticks);
                        using (var document = context.GetLazyString(error.Document))
                        using (var action = context.GetLazyString(error.Action))
                        using (var e = context.GetLazyString(error.Error))
                        {
                            var tvb = new TableValueBuilder
                            {
                                {(byte*) &ticksBigEndian, sizeof (long)},
                                {document.Buffer, document.Size},
                                {action.Buffer, action.Size},
                                {e.Buffer, e.Size}
                            };
                            table.Insert(tvb);
                        }
                    }

                    CleanupErrors(table);
                }

                tx.Commit();

                return result;
            }
        }

        private void CleanupErrors(Table table)
        {
            if (table.NumberOfEntries <= MaxNumberOfKeptErrors)
                return;

            var numberOfEntriesToDelete = table.NumberOfEntries - MaxNumberOfKeptErrors;
            table.DeleteForwardFrom(_errorsSchema.Indexes[IndexSchema.ErrorTimestampsSlice], Slices.BeforeAllKeys, false, numberOfEntriesToDelete);
        }

        public static IndexType ReadIndexType(string name, StorageEnvironment environment)
        {
            using (var tx = environment.ReadTransaction())
            {
                var statsTree = tx.ReadTree(IndexSchema.StatsTree);
                if (statsTree == null)
                    throw new InvalidOperationException($"Index '{name}' does not contain 'Stats' tree.");

                if (statsTree.TryRead(IndexSchema.TypeSlice, out var reader) == false)
                    throw new InvalidOperationException($"Stats tree does not contain 'Type' entry in index '{name}'.");

                return (IndexType)reader.ReadLittleEndianInt32();
            }
        }

        public static string ReadDatabaseId(string name, StorageEnvironment environment)
        {
            using (var tx = environment.ReadTransaction())
            {
                var statsTree = tx.ReadTree(IndexSchema.StatsTree);
                if (statsTree == null)
                    throw new InvalidOperationException($"Index '{name}' does not contain 'Stats' tree.");

                // null for backward compatibility
                return statsTree.ReadStringOrDefault(IndexSchema.DatabaseIdSlice, null);
            }
        }

        public static SearchEngineType ReadSearchEngineType(string name, StorageEnvironment environment)
        {
            using (var tx = environment.ReadTransaction())
            {
                var configurationTree = tx.ReadTree(IndexSchema.ConfigurationTree);
                if (configurationTree == null)
                {
                    throw new InvalidOperationException($"Index '{name}' does not contain {nameof(IndexSchema.ConfigurationTree)}' tree.");
                }

                if (configurationTree.TryRead(IndexSchema.SearchEngineType, out var reader) == false)
                {
                    return SearchEngineType.None;
                }

                if (Enum.TryParse(reader.ToStringValue(), out SearchEngineType persistedSearchEngineType) == false)
                {
                    throw new InvalidOperationException($"Index '{name}' does not contain valid {nameof(SearchEngineType)} property. It contains: {reader.ToStringValue()}.");
                }

                return persistedSearchEngineType;
            }
        }

        public static IndexSourceType ReadIndexSourceType(string name, StorageEnvironment environment)
        {
            using (var tx = environment.ReadTransaction())
            {
                var statsTree = tx.ReadTree(IndexSchema.StatsTree);
                if (statsTree == null)
                    throw new InvalidOperationException($"Index '{name}' does not contain 'Stats' tree.");

                if (statsTree.TryRead(IndexSchema.SourceTypeSlice, out var reader) == false)
                    return IndexSourceType.Documents; // backward compatibility

                return (IndexSourceType)reader.ReadLittleEndianInt32();
            }
        }

        public unsafe void WriteReferences(CurrentIndexingScope indexingScope, RavenTransaction tx)
        {
            // IndexSchema:
            // having 'Users' and 'Addresses' we will end up with
            //
            // #Users (tree) - splitted by collection so we can easily return all items of same collection to the indexing function
            // |- addresses/1 (key) -> [ users/1, users/2 ]
            // |- addresses/2 (key) -> [ users/3 ]
            //
            // References (tree) - used in delete operations
            // |- users/1 -> [ addresses/1 ]
            // |- users/2 -> [ addresses/1 ]
            // |- users/3 -> [ addresses/2 ]
            //
            // $Users (tree) - holding highest visible etag of 'referenced collection' per collection, so we will have a starting point for references processing
            // |- Addresses (key) -> 5
            if (indexingScope.ReferencesByCollection != null)
                ReferencesForDocuments.WriteReferences(indexingScope.ReferencesByCollection, tx);

            if (indexingScope.ReferencesByCollectionForCompareExchange != null)
                ReferencesForCompareExchange.WriteReferences(indexingScope.ReferencesByCollectionForCompareExchange, tx);
        }

        public void Rename(string name)
        {
            if (_index.Definition.Name == name)
                return;

            using (_contextPool.AllocateOperationContext(out TransactionOperationContext context))
            using (var tx = context.OpenWriteTransaction())
            {
                _index.Definition.Rename(name, context, _environment.Options);

                tx.Commit();
            }
        }

        internal HashSet<string> ReadIndexTimeFields()
        {
            HashSet<string> fields;
            var searchEngineType = ReadSearchEngineType(_index.Name, _environment);
            using (var tx = _environment.ReadTransaction())
            {
                fields = searchEngineType == SearchEngineType.Corax
                    ? Corax.Utils.TimeFields.ReadTimeFieldsNames(tx)
                    : ReadLuceneTimeFields(tx);
            }

            return fields;

            HashSet<string> ReadLuceneTimeFields(Transaction tx)
            {
                HashSet<string> container = new();
                var fieldsTree = tx.ReadTree(IndexSchema.FieldsTree);
                if (fieldsTree != null)
                {
                    using (var it = fieldsTree.MultiRead(IndexSchema.TimeSlice))
                    {
                        if (it.Seek(Slices.BeforeAllKeys))
                        {
                            do
                            {
                                container.Add(it.CurrentKey.ToString());
                            } while (it.MoveNext());
                        }
                    }
                }

                return container;
            }
        }

        internal void WriteIndexTimeFields(RavenTransaction tx, HashSet<string> timeFieldsToAdd)
        {
            if (_index.SearchEngineType == SearchEngineType.Corax)
            {
                Corax.Utils.TimeFields.WriteTimeFieldsNames(tx.InnerTransaction, timeFieldsToAdd);
            }
            else
            {
                var fieldsTree = tx.InnerTransaction.CreateTree(IndexSchema.FieldsTree);

                foreach (var fieldName in timeFieldsToAdd)
                    fieldsTree.MultiAdd(IndexSchema.TimeSlice, fieldName);
            }
        }
        
        internal Dictionary<string, int> ReadVectorDimensions()
        {
            // (string FieldName, int VectorSizeInBytes)
            Dictionary<string, int> container = new();

            using (var tx = _environment.ReadTransaction())
            {
                var vectorDimensionsTree = tx.ReadTree(IndexSchema.VectorDimensionsTree);
                
                if (vectorDimensionsTree != null)
                {
                    using (var it = vectorDimensionsTree.Iterate(prefetch: false))
                    {
                        if (it.Seek(Slices.BeforeAllKeys))
                        {
                            do
                            {
                                container.Add(it.CurrentKey.ToString(), Convert.ToInt32(it.CreateReaderForCurrent().ToStringValue()));
                            } while (it.MoveNext());
                        }
                    }
                }
            }

            return container;
        }

        internal static void WriteVectorDimensions(RavenTransaction tx, Dictionary<string, int> vectorDimensionsToAdd)
        {
            var fieldsTree = tx.InnerTransaction.CreateTree(IndexSchema.VectorDimensionsTree);
            
            foreach (var kvp in vectorDimensionsToAdd)
                fieldsTree.Add(kvp.Key, kvp.Value.ToString());
        }

        internal Dictionary<string, string> ReadEmbeddingsGenerationTaskIdentifiers()
        {
            var vectorSourceAiTaskIdentifiers = new Dictionary<string, string>();
            using (var tx = _environment.ReadTransaction())
            {
                var vectorSourceAiTaskIdentifiersTree = tx.ReadTree(IndexSchema.EmbeddingsGenerationTaskIdentifiers);
                if (vectorSourceAiTaskIdentifiersTree is null)
                    return vectorSourceAiTaskIdentifiers;
                
                using (var it = vectorSourceAiTaskIdentifiersTree.Iterate(prefetch: false))
                {
                    if (it.Seek(Slices.BeforeAllKeys))
                    {
                        do
                        {
                            var key = it.CurrentKey.ToString();
                            var valueAsString = it.CreateReaderForCurrent().ToStringValue();
                            vectorSourceAiTaskIdentifiers.Add(key, valueAsString);
                        } while (it.MoveNext());
                    }
                }
            }

            return vectorSourceAiTaskIdentifiers;
        }
        
        internal static void WriteEmbeddingsGenerationTaskIdentifiers(RavenTransaction tx, Dictionary<string, string> vectorSourceAiTaskIdentifierToAdd)
        {
            var fieldsTree = tx.InnerTransaction.CreateTree(IndexSchema.EmbeddingsGenerationTaskIdentifiers);
            
            foreach (var kvp in vectorSourceAiTaskIdentifierToAdd)
                fieldsTree.Add(kvp.Key, kvp.Value);
        }
        
        internal Dictionary<string, string[]> ReadEmbeddingsGenerationPaths()
        {
            var embeddingsGenerationPaths = new Dictionary<string, string[]>();
            using (var tx = _environment.ReadTransaction())
            {
                var embeddingsGenerationPathsTree = tx.ReadTree(IndexSchema.EmbeddingsGenerationPaths);
                if (embeddingsGenerationPathsTree is null)
                    return embeddingsGenerationPaths;
                
                using (var it = embeddingsGenerationPathsTree.Iterate(prefetch: false))
                {
                    if (it.Seek(Slices.BeforeAllKeys))
                    {
                        do
                        {
                            var paths = new List<string>();
                            using (var pathsIt = embeddingsGenerationPathsTree.MultiRead(it.CurrentKey))
                            {
                                if (pathsIt.Seek(Slices.BeforeAllKeys))
                                {
                                    do
                                    {
                                        paths.Add(pathsIt.CurrentKey.ToString());
                                    } while (pathsIt.MoveNext());
                                }
                            }

                            embeddingsGenerationPaths.Add(it.CurrentKey.ToString(), paths.ToArray());
                        } while (it.MoveNext());
                    }
                }
            }

            return embeddingsGenerationPaths;
        }
        
        internal static void WriteEmbeddingsGenerationPaths(RavenTransaction tx, Dictionary<string, string[]> embeddingsGenerationPathsToAdd)
        {
            var fieldsTree = tx.InnerTransaction.CreateTree(IndexSchema.EmbeddingsGenerationPaths);
            
            foreach (var kvp in embeddingsGenerationPathsToAdd)
            {
                foreach (var path in kvp.Value)
                    fieldsTree.MultiAdd(kvp.Key, path);
            }
        }
        
        internal Dictionary<string, VectorEmbeddingType> ReadIndexEmbeddingType()
        {
            var embeddingTypeStorage = new Dictionary<string, VectorEmbeddingType>();
            using (var tx = _environment.ReadTransaction())
            {
                var vectorEmbeddingTypeTree = tx.ReadTree(IndexSchema.VectorSourceEmbeddingType);
                if (vectorEmbeddingTypeTree is null)
                    return embeddingTypeStorage;

                using (var it = vectorEmbeddingTypeTree.Iterate(prefetch: false))
                {
                    if (it.Seek(Slices.BeforeAllKeys))
                    {
                        do
                        {
                            var key = it.CurrentKey.ToString();
                            var valueAsString = it.CreateReaderForCurrent().ToStringValue();
                            var parsingResult = Enum.TryParse(valueAsString.AsSpan(), out VectorEmbeddingType currentEmbedding);
                            PortableExceptions.ThrowIfNot<InvalidDataException>(parsingResult, $"Unknown embedding type: {valueAsString}.");
                            
                            embeddingTypeStorage.Add(key, currentEmbedding);
                        } while (it.MoveNext());
                    }
                }

            }

            return embeddingTypeStorage;
        }
        
        internal static void WriteIndexEmbeddingType(RavenTransaction tx, Dictionary<string, VectorEmbeddingType> vectorEmbeddingTypeToAdd)
        {
            var fieldsTree = tx.InnerTransaction.CreateTree(IndexSchema.VectorSourceEmbeddingType);
            
            foreach (var kvp in vectorEmbeddingTypeToAdd)
                fieldsTree.Add(kvp.Key, kvp.Value.ToString());
        }

        internal sealed class IndexSchema
        {
            public const string ConfigurationTree = "Configuration";

            public const string StatsTree = "Stats";

            public const string EtagsTree = "Etags";

            public const string FieldsTree = "Fields";

            public const string EtagsTombstoneTree = "Etags.Tombstone";

            public const string EtagsTimeSeriesDeletedRangeTree = "Etags.TimeSeriesDeletedRange";

            public const string References = "References";

            public const string ReferencesForCompareExchange = "ReferencesForCompareExchange";

            public const string LastDocumentEtagOnIndexCreationTree = "LastDocumentEtagOnIndexCreation";

            public const string VectorDimensionsTree = "VectorDimensions";
            public const string VectorSourceEmbeddingType = "VectorSourceEmbeddingType";
            public const string EmbeddingsGenerationTaskIdentifiers = "EmbeddingGenerationIdentifiers";
            public const string EmbeddingsGenerationPaths = "EmbeddingGenerationPaths";

            public static readonly Slice TypeSlice;

            public static readonly Slice DatabaseIdSlice;

            public static readonly Slice SourceTypeSlice;
            
            public static readonly Slice ArchivedDataProcessingBehaviorSlice;

            public static readonly Slice CreatedTimestampSlice;

            public static readonly Slice MapAttemptsSlice;

            public static readonly Slice MapSuccessesSlice;

            public static readonly Slice MapErrorsSlice;

            public static readonly Slice MapReferencedAttemptsSlice;

            public static readonly Slice MapReferenceSuccessesSlice;

            public static readonly Slice MapReferenceErrorsSlice;

            public static readonly Slice ReduceAttemptsSlice;

            public static readonly Slice ReduceSuccessesSlice;

            public static readonly Slice ReduceErrorsSlice;

            public static readonly Slice LastIndexingTimeSlice;
            
            public static readonly Slice ElapsedSinceQueriedSlice;

            public static readonly Slice StateSlice;

            public static readonly Slice ErrorTimestampsSlice;

            public static readonly Slice MaxNumberOfOutputsPerDocument;

            public static readonly Slice EntriesCount;

            public static readonly Slice TimeSlice;

            public static readonly Slice SearchEngineType;

            public static readonly Slice CoraxComplexFieldIndexingBehavior;

            public static readonly Slice ReferencesSlice;

            public static readonly Slice ReferencesForCompareExchangeSlice;

            static IndexSchema()
            {
                using (StorageEnvironment.GetStaticContext(out var ctx))
                {
                    Slice.From(ctx, References, ByteStringType.Immutable, out ReferencesSlice);
                    Slice.From(ctx, ReferencesForCompareExchange, ByteStringType.Immutable, out ReferencesForCompareExchangeSlice);
                    Slice.From(ctx, "Type", ByteStringType.Immutable, out TypeSlice);
                    Slice.From(ctx, "DatabaseId", ByteStringType.Immutable, out DatabaseIdSlice);
                    Slice.From(ctx, "SourceType", ByteStringType.Immutable, out SourceTypeSlice);
                    Slice.From(ctx, "CreatedTimestamp", ByteStringType.Immutable, out CreatedTimestampSlice);
                    Slice.From(ctx, "MapAttempts", ByteStringType.Immutable, out MapAttemptsSlice);
                    Slice.From(ctx, "MapReferencedAttempts", ByteStringType.Immutable, out MapReferencedAttemptsSlice);
                    Slice.From(ctx, "MapSuccesses", ByteStringType.Immutable, out MapSuccessesSlice);
                    Slice.From(ctx, "MapReferenceSuccesses", ByteStringType.Immutable, out MapReferenceSuccessesSlice);
                    Slice.From(ctx, "MapErrors", ByteStringType.Immutable, out MapErrorsSlice);
                    Slice.From(ctx, "MapReferenceErrors", ByteStringType.Immutable, out MapReferenceErrorsSlice);
                    Slice.From(ctx, "ReduceAttempts", ByteStringType.Immutable, out ReduceAttemptsSlice);
                    Slice.From(ctx, "ReduceSuccesses", ByteStringType.Immutable, out ReduceSuccessesSlice);
                    Slice.From(ctx, "ReduceErrors", ByteStringType.Immutable, out ReduceErrorsSlice);
                    Slice.From(ctx, "LastIndexingTime", ByteStringType.Immutable, out LastIndexingTimeSlice);
                    Slice.From(ctx, "ElapsedSinceQueried", ByteStringType.Immutable, out ElapsedSinceQueriedSlice);
                    Slice.From(ctx, "Priority", ByteStringType.Immutable, out _);
                    Slice.From(ctx, "State", ByteStringType.Immutable, out StateSlice);
                    Slice.From(ctx, "ErrorTimestamps", ByteStringType.Immutable, out ErrorTimestampsSlice);
                    Slice.From(ctx, "MaxNumberOfOutputsPerDocument", ByteStringType.Immutable, out MaxNumberOfOutputsPerDocument);
                    Slice.From(ctx, "EntriesCount", ByteStringType.Immutable, out EntriesCount);
                    Slice.From(ctx, "Time", ByteStringType.Immutable, out TimeSlice);
                    Slice.From(ctx, nameof(Client.Documents.Indexes.SearchEngineType), ByteStringType.Immutable, out SearchEngineType);
                    Slice.From(ctx, nameof(ArchivedDataProcessingBehavior), ByteStringType.Immutable, out ArchivedDataProcessingBehaviorSlice);
                    Slice.From(ctx, nameof(CoraxComplexFieldIndexingBehavior), ByteStringType.Immutable, out CoraxComplexFieldIndexingBehavior);
                }
            }
        }

        public StorageEnvironment Environment()
        {
            return _environment;
        }
    }
}

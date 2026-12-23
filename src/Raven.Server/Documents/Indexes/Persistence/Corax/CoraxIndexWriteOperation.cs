using System;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.CompilerServices;
using System.Threading;
using Corax;
using Corax.Mappings;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Indexes.Vector;
using Raven.Server.Documents.Indexes.Static;
using Raven.Server.Exceptions;
using Raven.Server.Utils;
using Sparrow.Json;
using Sparrow.Logging;
using Sparrow.Server;
using Sparrow.Server.Logging;
using Voron;
using Voron.Impl;
using Constants = Raven.Client.Constants;
using IndexWriter = Corax.Indexing.IndexWriter;
using VectorOptions = Corax.Mappings.VectorOptions;

namespace Raven.Server.Documents.Indexes.Persistence.Corax
{
    public class CoraxIndexWriteOperation : IndexWriteOperationBase
    {

        public const int MaximumPersistedCapacityOfCoraxWriter = 512;
        private readonly IndexWriter _indexWriter;
        private readonly CoraxDocumentConverterBase _converter;
        private readonly IndexFieldsMappingBuilder _dynamicFieldsBuilder;
        private IndexFieldsMapping _dynamicFields;
        private readonly CurrentIndexingScope _indexingScope;
        private readonly ByteStringContext _allocator;
        private readonly CoraxIndexPersistence _persistence;

        public CoraxIndexWriteOperation(Index index, Transaction writeTransaction, CoraxDocumentConverterBase converter, RavenLogger logger) : base(index, logger)
        {
            _converter = converter;
            _persistence = index.IndexPersistence as CoraxIndexPersistence;
            var knownFields = _converter.GetKnownFieldsForWriter();
            _indexingScope = CurrentIndexingScope.Current;
            if (_indexingScope != null)
            {
                _indexingScope.OnNewDynamicField += UpdateDynamicFieldsBindings;
                _indexingScope.DynamicFields ??= new Dictionary<string, IndexField>();
            }
            _allocator = writeTransaction.Allocator;
            try
            {
                _indexWriter = new IndexWriter(writeTransaction, knownFields, new SupportedFeatures(
                    isPhraseQuerySupported: index.Definition.Version >= IndexDefinitionBaseServerSide.IndexVersion.PhraseQuerySupportInCoraxIndexes,
                    isStoreOnlySupported: index.Definition.Version >= IndexDefinitionBaseServerSide.IndexVersion.StoreOnlySupportInCoraxIndexes,
                    isPaginationBasedOnEntryIdSupported: index.Definition.Version >= IndexDefinitionBaseServerSide.IndexVersion.CoraxPagingBasedOnEntriesId_62,
                    isNumericalValuesWithoutFrequenciesSupported: IndexDefinitionBaseServerSide.IndexVersion.IsNumericTreesWithoutFrequenciesSupported(index.Definition.Version)))
                {
                    MaximumConcurrentBatchesForHnswAcceleration = index.Configuration.MaximumConcurrentBatchesForHnswAcceleration
                };
            }
            catch (Exception e) when (e.IsOutOfMemory())
            {
                throw;
            }
            catch (Exception e)
            {
                throw new IndexWriteException(e);
            }

            _dynamicFieldsBuilder = IndexFieldsMappingBuilder.CreateForWriter(true);
            try
            {
                _dynamicFieldsBuilder
                    .AddDefaultAnalyzer(knownFields.DefaultAnalyzer)
                    .AddExactAnalyzer(knownFields.ExactAnalyzer)
                    .AddSearchAnalyzer(knownFields.SearchAnalyzer);
            }
            catch
            {
                _dynamicFieldsBuilder.Dispose();
                throw;
            }

            UpdateDynamicFieldsBindings();
        }
        
        public override void Commit(IndexingStatsScope stats, CancellationToken token)
        {
            if (_indexWriter == null)
                return;

            using (var commitStats = stats.For(IndexingOperation.Corax.Commit))
            {
                if (_persistence != null)
                    _persistence.ActiveWriter = _indexWriter;
                try
                {
                    _indexWriter.Commit(new CoraxIndexingStats(commitStats), token);

                    // RecreateSearcher fires later from the outer storage tx's commit hook,
                    // by which time the writer reference is gone. Snapshot the dirty sets now
                    // so the post-commit cache update has the data it needs.
                    if (_persistence != null)
                        _persistence.PendingDirtyVectorSets = _indexWriter.DirtyVectorSets;
                }
                finally
                {
                    if (_persistence != null)
                        _persistence.ActiveWriter = null;
                }
            }
        }

        public override void UpdateDocument(
            LazyStringValue key, LazyStringValue sourceDocumentId, object document, IndexingStatsScope stats, JsonOperationContext indexContext)
        {
            EnsureValidStats(stats);
            using (var builder = _indexWriter.Update(key.AsSpan()))
            {

                using (Stats.AddStats.Start())
                {
                    if (_converter.SetDocument(key, sourceDocumentId, document, indexContext, builder))
                    {
                        stats.RecordIndexingOutput();
                        builder.EndWriting();
                        return;
                    }

                    _indexWriter.ReduceModificationCount();
                }

                builder.EndWriting();
            }
        }

        public override void IndexDocument(LazyStringValue key, LazyStringValue sourceDocumentId, object document, IndexingStatsScope stats,
            JsonOperationContext indexContext)
        {
            EnsureValidStats(stats);
            using (var builder = _indexWriter.Index(key.AsSpan()))
            {

                using (Stats.AddStats.Start())
                {
                    if (_converter.SetDocument(key, sourceDocumentId, document, indexContext, builder))
                        stats.RecordIndexingOutput();
                    else
                        _indexWriter.ReduceModificationCount();
                }

                builder.EndWriting();
            }
        }

        public void UpdateDynamicFieldsBindings()
        {
            if (_indexingScope == null)
                return; // only from tests
            
            foreach (var (fieldName, fieldIndexing) in _indexingScope.DynamicFields)
            {
                using var _ = Slice.From(_allocator, fieldName, out var slice);
                VectorOptions vectorOptions = null;
                if (fieldIndexing.Vector != null)
                {
                    vectorOptions = new()
                    {
                        NumberOfCandidates = fieldIndexing.Vector.NumberOfCandidatesForIndexing!.Value,
                        NumberOfEdges = fieldIndexing.Vector.NumberOfEdges!.Value,
                        VectorEmbeddingType = fieldIndexing.Vector.DestinationEmbeddingType switch
                        {
                            VectorEmbeddingType.Binary => Voron.Data.Graphs.VectorEmbeddingType.Binary,
                            VectorEmbeddingType.Int8 => Voron.Data.Graphs.VectorEmbeddingType.Int8,
                            VectorEmbeddingType.Single => Voron.Data.Graphs.VectorEmbeddingType.Single,
                            _ => throw new ArgumentOutOfRangeException(nameof(fieldIndexing.Vector.DestinationEmbeddingType),
                                fieldIndexing.Vector.DestinationEmbeddingType, null)
                        }
                    };
                }
                
                _dynamicFieldsBuilder.AddDynamicBinding(slice, FieldIndexingIntoFieldIndexingMode(fieldIndexing.Indexing), fieldIndexing.Storage== FieldStorage.Yes, vectorOptions);
            }

            _dynamicFields = _dynamicFieldsBuilder.Build();
            _indexWriter.UpdateDynamicFieldsMapping(_dynamicFields);
            
            FieldIndexingMode FieldIndexingIntoFieldIndexingMode(FieldIndexing option) => option switch
            {
                FieldIndexing.Search => FieldIndexingMode.Search,
                FieldIndexing.Exact => FieldIndexingMode.Exact,
                FieldIndexing.Default => FieldIndexingMode.Normal,
                FieldIndexing.No => FieldIndexingMode.No,
                _ => throw new ArgumentOutOfRangeException(nameof(option), option, null)
            };
        }

        public override long EntriesCount() => _indexWriter.GetNumberOfEntries();

        public override (long RamSizeInBytes, long FilesAllocationsInBytes, long UnmanagedAllocationsInBytes) GetAllocations()
        {
            return (RamSizeInBytes: 0, FilesAllocationsInBytes: 0, UnmanagedAllocationsInBytes: _indexWriter.EntriesAllocatorTotalAllocationsInBytes);
        }

        public override void Optimize(CancellationToken token)
        {
            // Lucene method
        }

        public override void Delete(LazyStringValue key, IndexingStatsScope stats)
        {
            EnsureValidStats(stats);
            
            using (Stats.DeleteStats.Start())
                _indexWriter.TryDeleteEntry(key.AsReadOnlySpan());
        }

        public override void DeleteByPrefix(LazyStringValue key, IndexingStatsScope stats)
        {
            EnsureValidStats(stats);

            using (Stats.DeleteStats.Start())
                _indexWriter.DeleteByPrefix(key.AsReadOnlySpan());
        }

        /// <summary>
        /// Should be called to delete whole entry or entires, not only one field.
        /// </summary>
        private void DeleteByField(string fieldName, LazyStringValue key, IndexingStatsScope stats)
        {
            EnsureValidStats(stats);
            
            using (Stats.DeleteStats.Start())
                _indexWriter.TryDeleteEntryByField(fieldName, key.ToString(CultureInfo.InvariantCulture));
        }

        public override void DeleteBySourceDocument(LazyStringValue sourceDocumentId, IndexingStatsScope stats)
        {
            EnsureValidStats(stats);

            using (var _ = Stats.DeleteStats.Start())
            {
                _indexWriter.TryDeleteEntryByField(
                    Constants.Documents.Indexing.Fields.SourceDocumentIdFieldName,
                    sourceDocumentId.ToString(CultureInfo.InvariantCulture));
            }
        }

        public override void DeleteReduceResult(LazyStringValue reduceKeyHash, IndexingStatsScope stats)
        {
            DeleteByField(Constants.Documents.Indexing.Fields.ReduceKeyHashFieldName, reduceKeyHash, stats);
            
            if (_logger.IsDebugEnabled)
                _logger.Debug($"Deleted document for '{_indexName}'. Reduce key hash: {reduceKeyHash}.");
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void EnsureValidStats(IndexingStatsScope stats)
        {
            if (_statsInstance == stats)
                return;

            _statsInstance = stats;

            Stats.DeleteStats = stats.For(IndexingOperation.Corax.Delete, start: false);
            Stats.AddStats = stats.For(IndexingOperation.Corax.AddDocument, start: false);
            Stats.ConvertStats = stats.For(IndexingOperation.Corax.Convert, start: false);
        }
        
        public override void Dispose()
        {
            _indexWriter?.Dispose();
            _dynamicFieldsBuilder?.Dispose();
            _dynamicFields?.Dispose();
            if (_converter.StringsListForEnumerableScope?.Capacity > MaximumPersistedCapacityOfCoraxWriter)
            {
                //We want to make sure we didn't persist too much memory for our enumerable writer.
                _converter.DoublesListForEnumerableScope = null;
                _converter.LongsListForEnumerableScope = null;
                _converter.StringsListForEnumerableScope = null;
                _converter.BlittableJsonReaderObjectsListForEnumerableScope = null;
            }
            else
            {
                _converter.DoublesListForEnumerableScope?.Clear();
                _converter.LongsListForEnumerableScope?.Clear();
                _converter.StringsListForEnumerableScope?.Clear();
                _converter.BlittableJsonReaderObjectsListForEnumerableScope?.Clear();
            }
        }
    }
}

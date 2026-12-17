using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Corax.Analyzers;
using Corax.Mappings;
using Corax.Pipeline;
using Corax.Querying.Matches;
using Corax.Querying.Matches.Meta;
using Corax.Querying.Matches.SortingMatches.Meta;
using Corax.Querying.Matches.TermsProviders;
using Corax.Utils;
using Sparrow;
using Sparrow.Server;
using Voron;
using Voron.Data;
using Voron.Data.BTrees;
using Voron.Data.CompactTrees;
using Voron.Data.Containers;
using Voron.Data.Fixed;
using Voron.Data.Graphs;
using Voron.Data.Lookups;
using Voron.Impl;
using InvalidOperationException = System.InvalidOperationException;
using static Voron.Data.CompactTrees.CompactTree;
using Voron.Util;

namespace Corax.Querying;

public sealed unsafe partial class IndexSearcher : IDisposable
{
    internal static readonly long BitmapMemoryRequiredThresholdInBytes = new Size(32, SizeUnit.Megabytes).GetValue(SizeUnit.Bytes);
    private const int DocumentBoostLookupRatio = 32;
    internal readonly Transaction _transaction;
    private Dictionary<string, Slice> _dynamicFieldNameMapping;

    private readonly IndexFieldsMapping _fieldMapping;
    private Dictionary<Slice, Hnsw.SearchState> _vectorSearchStateCache;
    private IReadOnlyDictionary<Slice, HnswIndexCache> _vectorNodeCaches;
    private HashSet<string> _fieldsWithMultipleTerms;
    private HashSet<long> _nullTermsMarkers;
    private HashSet<long> _nonExistingTermsMarkers;
    private long[] _vectorFieldsMarkers;
    // Searcher-lifetime scratch key handed to EntryTermsReaders created via GetEntryTermsReader
    // without an explicit key. Acquired lazily from the pool on first use and released in Dispose.
    private CompactKey _sharedEntryReaderKey;
    private Tree _persistedDynamicTreeAnalyzer;
    private bool _nullTermsMarkersLoaded;
    private bool _nonExistingTermsMarkersLoaded;
    
    public bool IsAccelerated => AdvInstructionSet.IsAcceleratedVector256 && (_testingConfiguration?.IsAccelerated ?? true);

    public long NumberOfEntries => _entryIdToLocation?.NumberOfEntries ?? 0;

    private EntryIdPaginationSupportStatus? _entryIdPaginationSupportStatus;

    private long? _lastEntryId;
    
    /// <summary>
    /// Used for testing purposes only.
    /// </summary>
    internal CoraxTestingConfiguration _testingConfiguration;

    public void SetTestingConfiguration(CoraxTestingConfiguration testingConfiguration) => _testingConfiguration = testingConfiguration;

    
    public long LastEntryId
    {
        get
        {
            if (_lastEntryId is null)
            {
                _lastEntryId = _metadataTree?.ReadInt64(Constants.IndexWriter.LastEntryIdSlice) ?? 0;
            }

            return _lastEntryId.Value;
        }
    }

    public EntryIdPaginationSupportStatus EntryIdPaginationSupportStatus
    {
        get
        {
            if (_entryIdPaginationSupportStatus is null)
            {

                var persistedConfiguration = _metadataTree?.ReadInt64(Constants.IndexWriter.PaginationBasedOnEntryIdSupportStatus);
                _entryIdPaginationSupportStatus = persistedConfiguration.HasValue
                    ? (EntryIdPaginationSupportStatus)persistedConfiguration.Value
                    : EntryIdPaginationSupportStatus.Unknown;
            }

            return _entryIdPaginationSupportStatus.Value;
        }
    }

    public ByteStringContext Allocator => _transaction.Allocator;

    internal Transaction Transaction => _transaction;

    private readonly bool _ownsTransaction;
    private readonly bool _ownsIndexMapping;

    private Tree _metadataTree;
    private Tree _multipleTermsInField;
    private Tree _fieldsTree;
    private Tree _entriesToTermsTree;
    private Tree _entriesToTermsMaxTree;
    private Tree _entriesToSpatialTree;
    private Tree _nullPostingListsTree;
    private Tree _nonExistingPostingListsTree;
    private long _dictionaryId;
    private Lookup<Int64LookupKey> _entryIdToLocation;
    public FieldsCache FieldCache;
    /// <summary>Query plan cache. Lazily initialized to a new instance on first use.
    /// Set externally to share compiled plans across IndexSearcher instances
    /// (e.g., per-index-instance lifetime via CoraxIndexPersistence).</summary>
    private Planning.PlanCache _planCache;
    public Planning.PlanCache PlanCache { get => _planCache ??= new(); set => _planCache = value; }
    private bool _nullPostingListsTreeLoaded;
    private bool _nonExistingPostingListsTreeLoaded;

    public long MaxFacetQueryFilterSizeInBytes = 128 * 1024 * 1024;

    public bool AssumeMultipleTermsInEveryField;
 
    public bool DocumentsAreBoosted => GetDocumentBoostTree().NumberOfEntries > 0;

    
    // The reason why we want to have the transaction open for us is so that we avoid having
    // to explicitly provide the index searcher with opening semantics and also every new
    // searcher becomes essentially a unit of work which makes reusing assets tracking more explicit.
    public IndexSearcher(StorageEnvironment environment, IndexFieldsMapping fieldsMapping) : this(fieldsMapping)
    {
        _ownsTransaction = true;
        _transaction = environment.ReadTransaction();
        Init();
    }

    public IndexSearcher(Transaction tx, IndexFieldsMapping fieldsMapping) : this(fieldsMapping)
    {
        _ownsTransaction = false;
        _transaction = tx;
        Init();
    }
    
    private IndexSearcher(IndexFieldsMapping fieldsMapping)
    {
        if (fieldsMapping is null)
        {
            _ownsIndexMapping = true;
            using var builder = IndexFieldsMappingBuilder.CreateForReader();
            _fieldMapping = builder.Build();
        }
        else
        {
            _fieldMapping = fieldsMapping;
        }
    }

    private void Init()
    {
        _fieldsTree = _transaction.ReadTree(Constants.IndexWriter.FieldsSlice);
        _entriesToTermsTree = _transaction.ReadTree(Constants.IndexWriter.EntriesToTermsSlice);
        _metadataTree = _transaction.ReadTree(Constants.IndexMetadataSlice);
        _multipleTermsInField = _transaction.ReadTree(Constants.IndexWriter.MultipleTermsInField);
        _entryIdToLocation = _transaction.TryGetLookupFor<Int64LookupKey>(Constants.IndexWriter.EntryIdToLocationSlice, out var entryIdToLocation) ? entryIdToLocation : null;
        _dictionaryId = CompactTree.GetDictionaryId(_transaction.LowLevelTransaction);
        FieldCache = new FieldsCache(_transaction, _fieldsTree);
    }
    
    public HashSet<long> NullTermsMarkers { get { InitializeSpecialTermsMarkers(); return _nullTermsMarkers; } }
    public HashSet<long> NonExistingTermsMarkers { get { InitializeSpecialTermsMarkers(); return _nonExistingTermsMarkers; } }
    public long[] VectorFieldsMarkers { get { InitializeSpecialTermsMarkers(); return _vectorFieldsMarkers; } }
    public long DictionaryId => _dictionaryId;

    /// <summary>Batch-resolve entry IDs to container locations. Entry IDs MUST be sorted ascending. Unresolvable entries get -1.</summary>
    public void ResolveEntryLocations(ReadOnlySpan<long> entryIds, Span<long> containerLocations)
    {
        // A zero-entry index has no EntryIdToLocation lookup (see Init), so nothing is resolvable -> all -1.
        // Reachable in practice only via the empty-index path, where the driving match yields no entry ids.
        if (_entryIdToLocation == null)
        {
            containerLocations[..entryIds.Length].Fill(-1);
            return;
        }

        _entryIdToLocation.GetFor(entryIds, containerLocations, -1);
    }

    /// <summary>Reads the terms of a single entry.</summary>
    /// <remarks>
    /// Pass a caller-owned <paramref name="key"/> when two readers' decoded terms must be alive simultaneously.
    /// When omitted, the searcher's shared scratch key is used - safe ONLY because the keyless callers
    /// (phrase/spatial/vector/MoreLikeThis matches and the read-operation loops) consume one reader at a time.
    /// Two live readers sharing the scratch key would corrupt one's decoded terms.
    /// </remarks>
    public EntryTermsReader GetEntryTermsReader(long id, ref Page p, CompactKey key = null)
    {
        // A null _entryIdToLocation means a zero-entry index (see Init); treat as "entry not found" rather than NRE.
        if (_entryIdToLocation == null || _entryIdToLocation.TryGetValue(id, out var locLong) == false)
            throw new InvalidOperationException("Unable to find entry id: " + id);

        InitializeSpecialTermsMarkers();
        ContainerEntryId loc = (ContainerEntryId)locLong;
        var item = Container.MaybeGetFromSamePage(_transaction.LowLevelTransaction, ref p, loc);
        key ??= _sharedEntryReaderKey ??= _transaction.LowLevelTransaction.AcquireCompactKey();
        return new EntryTermsReader(_transaction.LowLevelTransaction, _nullTermsMarkers, _nonExistingTermsMarkers, item.Address, item.Length, _dictionaryId, _vectorFieldsMarkers, key);
    }

    internal void EncodeAndApplyAnalyzerForMultipleTerms(in FieldMetadata binding, ReadOnlySpan<char> term, ref ContextBoundNativeList<Slice> terms)
    {
        if (term.Length == 0 || term.SequenceEqual(Constants.EmptyStringCharSpan.Span))
        {
            terms.Add(Constants.EmptyStringSlice);
            return;
        }

        if (term.SequenceEqual(Constants.NullValueCharSpan.Span))
        {
            terms.Add(Constants.NullValueSlice);
            return;
        }

        using var _ = Allocator.Allocate(Encodings.Utf8.GetByteCount(term), out Span<byte> termBuffer);
        var byteCount = Encodings.Utf8.GetBytes(term, termBuffer);

        ApplyAnalyzerMultiTerms(binding, termBuffer[..byteCount], ref terms);
    }

    internal void ApplyAnalyzerMultiTerms(in FieldMetadata binding, ReadOnlySpan<byte> originalTerm, ref ContextBoundNativeList<Slice> terms)
    {
        Analyzer analyzer = binding.Analyzer;
        if (binding.FieldId == Constants.IndexWriter.DynamicField && binding.Mode is not (FieldIndexingMode.Exact or FieldIndexingMode.No) && analyzer is null)
        {
            analyzer = _fieldMapping.DefaultAnalyzer;
        }
        else if (binding.Mode is FieldIndexingMode.Exact || analyzer is null)
        {
            Allocator.AllocateDirect(originalTerm.Length, ByteStringType.Mutable, out var originalTermSliced);
            originalTerm.CopyTo(originalTermSliced.ToSpan());
            terms.Add(new Slice(originalTermSliced)); 
            return;
        }

        AnalyzeMultipleTerms(analyzer, originalTerm, ref terms);
    }
    
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private void AnalyzeMultipleTerms(Analyzer analyzer, ReadOnlySpan<byte> originalTerm, ref ContextBoundNativeList<Slice> terms)
    {
        analyzer.GetOutputBuffersSize(originalTerm.Length, out int outputSize, out int tokenSize);

        Debug.Assert(outputSize < 1024 * 1024, "Term size is too big for analyzer.");
        Debug.Assert(Unsafe.SizeOf<Token>() * tokenSize < 1024 * 1024, "Analyzer wants to create too much tokens.");

        var buffer = Analyzer.BufferPool.Rent(outputSize);
        var tokens = Analyzer.TokensPool.Rent(tokenSize);

        Span<byte> bufferSpan = buffer.AsSpan();
        Span<Token> tokensSpan = tokens.AsSpan();
        analyzer.Execute(originalTerm, ref bufferSpan, ref tokensSpan);
        for (int i = 0; i < tokensSpan.Length; i++)
        {
            var token = bufferSpan.Slice(tokensSpan[i].Offset, (int)tokensSpan[i].Length);
            Indexing.IndexWriter.CreateNormalizedTerm(Allocator, token, out var value);
            terms.Add(value);
        }

        Analyzer.TokensPool.Return(tokens);
        Analyzer.BufferPool.Return(buffer);
    }

    private Slice EncodeAndApplyAnalyzer(in FieldMetadata binding, Analyzer analyzer, ReadOnlySpan<char> term)
    {
        if (TryEncodeAndApplyAnalyzer(binding, analyzer, term, out var value) == false)
            throw new NotSupportedException($"Analyzer turned term: {term.ToString()} into multiple terms, which is not allowed in this case.");
        return value;
    }

    //Function used to generate Slice from query parameters.
    //We cannot dispose them before the whole query is executed because they are an integral part of IQueryMatch.
    //We know that the Slices are automatically disposed when the transaction is closed so we don't need to track them.
    public Slice EncodeAndApplyAnalyzer(in FieldMetadata binding, string term)
    {
        if (TryAnalyzeSingleToken(binding, term, out var value) == false)
            throw new NotSupportedException($"Analyzer turned term: {term} into multiple terms, which is not allowed in this case.");
        return value;
    }

    // Non-throwing counterpart of the span EncodeAndApplyAnalyzer: literal/empty/null fast-paths return true;
    // otherwise delegates to TryApplyAnalyzer, which returns false when the analyzer emits != 1 token.
    private bool TryEncodeAndApplyAnalyzer(in FieldMetadata binding, Analyzer analyzer, ReadOnlySpan<char> term, out Slice value)
    {
        if (term.Length == 0 || term.SequenceEqual(Constants.EmptyStringCharSpan.Span))
        {
            value = Constants.EmptyStringSlice;
            return true;
        }

        if (term.SequenceEqual(Constants.NullValueCharSpan.Span))
        {
            value = Constants.NullValueSlice;
            return true;
        }

        using var _ = Allocator.Allocate(Encodings.Utf8.GetByteCount(term), out Span<byte> termBuffer);
        var byteCount = Encodings.Utf8.GetBytes(term, termBuffer);

        return TryApplyAnalyzer(binding, analyzer, termBuffer.Slice(0, byteCount), out value);
    }

    /// <summary>
    /// Non-throwing single-token analysis for callers that resolve a SINGLE term's posting list id / document count
    /// (<see cref="GetTermPostingListId(in FieldMetadata, string)"/>, <see cref="NumberOfDocumentsUnderSpecificTerm{TData}"/>).
    /// Mirrors <see cref="EncodeAndApplyAnalyzer(in FieldMetadata, string)"/>'s literal fast-paths, but returns false
    /// (instead of throwing <see cref="NotSupportedException"/>) when the analyzer turns <paramref name="term"/> into
    /// more than one token: a multi-token input has no single posting list, so the caller resolves it as "absent".
    /// </summary>
    [SkipLocalsInit]
    public bool TryAnalyzeSingleToken(in FieldMetadata binding, string term, out Slice termSlice)
    {
        if (term is null)
        {
            termSlice = Constants.NullValueSlice;
            return true;
        }

        if (ReferenceEquals(term, Constants.BeforeAllKeys))
        {
            termSlice = Slices.BeforeAllKeys;
            return true;
        }

        if (ReferenceEquals(term, Constants.AfterAllKeys))
        {
            termSlice = Slices.AfterAllKeys;
            return true;
        }

        if (term.Length == 0 || term == Constants.EmptyString)
        {
            termSlice = Constants.EmptyStringSlice;
            return true;
        }

        if (term == Constants.NullValue)
        {
            termSlice = Constants.NullValueSlice;
            return true;
        }

        return TryEncodeAndApplyAnalyzer(binding, binding.Analyzer, term.AsSpan(), out termSlice);
    }
    
    // Non-throwing counterpart of ApplyAnalyzer. The exact / no-analyzer path is always a single literal token
    // (returns true); only the analyzed path can produce != 1 token, in which case it returns false.
    private bool TryApplyAnalyzer(in FieldMetadata binding, Analyzer analyzer, ReadOnlySpan<byte> originalTerm, out Slice value)
    {
        if (binding.FieldId == Constants.IndexWriter.DynamicField && binding.Mode is not (FieldIndexingMode.Exact or FieldIndexingMode.No))
        {
            analyzer = _fieldMapping.DefaultAnalyzer;
        }
        else if (binding.Mode is FieldIndexingMode.Exact || binding.Analyzer is null)
        {
            _ = Allocator.AllocateDirect(originalTerm.Length, ByteStringType.Mutable, out var originalTermSliced);
            originalTerm.CopyTo(new Span<byte>(originalTermSliced._pointer->Ptr, originalTerm.Length));

            value = new Slice(originalTermSliced);
            return true;
        }

        return TryAnalyzeTerm(analyzer, originalTerm, out value, out _);
    }

    private bool TryAnalyzeTerm(Analyzer analyzer, ReadOnlySpan<byte> originalTerm, out Slice value,
        out ByteStringContext<ByteStringMemoryCache>.InternalScope disposable)
    {
        analyzer.GetOutputBuffersSize(originalTerm.Length, out int outputSize, out int tokenSize);

        Debug.Assert(outputSize < 1024 * 1024, "Term size is too big for analyzer.");
        Debug.Assert(Unsafe.SizeOf<Token>() * tokenSize < 1024 * 1024, "Analyzer wants to create too much tokens.");

        var buffer = Analyzer.BufferPool.Rent(outputSize);
        var tokens = Analyzer.TokensPool.Rent(tokenSize);

        Span<byte> bufferSpan = buffer.AsSpan();
        Span<Token> tokensSpan = tokens.AsSpan();
        analyzer.Execute(originalTerm, ref bufferSpan, ref tokensSpan);

        bool isSingleToken = tokensSpan.Length == 1;
        if (isSingleToken)
        {
            disposable = Indexing.IndexWriter.CreateNormalizedTerm(Allocator, bufferSpan, out value);
        }
        else
        {
            disposable = default;
            value = default;
        }

        Analyzer.TokensPool.Return(tokens);
        Analyzer.BufferPool.Return(buffer);

        return isSingleToken;
    }
    
    public AllEntriesMatch AllEntries() => new(this, _transaction);
    
    public IQueryMatch EmptyMatch() => Matches.Meta.EmptyQueryMatch.Instance;

    public long GetDictionaryIdFor(Slice field)
    {
        var terms = GetTermsFor(field);
        return terms?.DictionaryId ?? -1;
    }
   
    /// <summary>Number of distinct terms recorded under <paramref name="field"/>'s compact tree, plus null if exists for this field.</summary>
    public long GetDistinctTermCountInField(in FieldMetadata field)
    {
        long termCount = 0;
        var fieldTree = GetTermsFor(field.FieldName);
        termCount += fieldTree?.NumberOfEntries ?? 0;

        if (TryGetPostingListForNull(field, out var nullPostingListId))
        {
            var nullPostingList = GetPostingList(nullPostingListId);
            termCount += nullPostingList?.State.NumberOfEntries ?? 0;
        }

        return termCount;
    }

    /// <summary>Whether a scan of the sort field's value tree, plus nulls and non-existing, reaches every entry.
    /// False for a mixed-type field: the scan would skip the entries holding the other types (RavenDB-27035).</summary>
    public bool SortFieldTreeCoversAllEntries(in FieldMetadata field, MatchCompareFieldType fieldType)
    {
        // a value of any type also writes a textual term, and null and non-existing are terms of their own, so this
        // tree has a row for every entry the sequence scan reaches
        if (fieldType == MatchCompareFieldType.Sequence)
            return (EntriesToTermsReader(field.FieldName)?.NumberOfEntries ?? 0) >= NumberOfEntries;

        Slice treeName;
        switch (fieldType)
        {
            case MatchCompareFieldType.Integer:
                IndexFieldsMappingBuilder.GetFieldNameForLongs(Allocator, field.FieldName, out treeName);
                break;
            case MatchCompareFieldType.Floating:
                IndexFieldsMappingBuilder.GetFieldNameForDoubles(Allocator, field.FieldName, out treeName);
                break;
            default:
                return false;
        }

        // only an entry holding several values for the field can sit in the value tree and in a marker list at once,
        // so the three counts below are disjoint exactly when the field holds none
        if (HasMultipleTermsInField(field))
            return false;

        // entries -> terms is keyed by entry id, so its count is the number of entries with a value in that tree
        long covered = EntriesToTermsReader(treeName)?.NumberOfEntries ?? 0;

        if (TryGetPostingListForNull(field, out var nullPostingListId))
            covered += GetPostingList(nullPostingListId)?.State.NumberOfEntries ?? 0;

        if (TryGetPostingListForNonExisting(field, out var nonExistingPostingListId))
            covered += GetPostingList(nonExistingPostingListId)?.State.NumberOfEntries ?? 0;

        return covered >= NumberOfEntries;
    }

    /// <summary>
    /// The number of terms a pass over the terms of the field visits, as <see cref="TextualAggregation"/> does: one per
    /// distinct value, plus one for null when any entry holds a null. <see cref="GetDistinctTermCountInField"/> adds the number
    /// of entries holding a null instead.
    /// </summary>
    public long GetNumberOfDistinctTermsInField(in FieldMetadata field)
    {
        if (_fieldsTree == null || _fieldsTree.TryGetCompactTreeFor(field.FieldName, out var fieldTree) == false)
            return 0;

        var numberOfTerms = fieldTree.NumberOfEntries;

        if (TryGetPostingListForNull(field, out var nullPostingListId) && GetPostingList(nullPostingListId)?.State.NumberOfEntries > 0)
            numberOfTerms++;

        return numberOfTerms;
    }

    public bool TryGetTermsOfField(in FieldMetadata field, out ExistsTermsProvider<Lookup<CompactKeyLookup>.ForwardIterator> existsTermsProvider)
    {
        return TryGetTermsOfField<Lookup<CompactKeyLookup>.ForwardIterator>(field, out existsTermsProvider);
    }

    public bool TryGetTermsOfField<TLookupIterator>(in FieldMetadata field, out ExistsTermsProvider<TLookupIterator> existsTermsProvider)
        where TLookupIterator : struct, ILookupIterator
    {
        var terms = GetTermsFor(field.FieldName);

        if (terms == null)
        {
            existsTermsProvider = default;
            return false;
        }

        existsTermsProvider = new ExistsTermsProvider<TLookupIterator>(this, terms, field);
        return true;
    }

    public List<string> GetFields()
    {
        List<string> fieldsInIndex = new();
        var fields = _transaction.ReadTree(Constants.IndexWriter.FieldsSlice);

        //Return an empty set when the index doesn't contain any fields. Case when index has 0 entries.
        if (fields is null)
            return fieldsInIndex;


        using (var it = fields.Iterate(false))
        {
            if (it.Seek(Slices.BeforeAllKeys))
            {
                do
                {
                    if (it.CurrentKey.EndsWith(Constants.IndexWriter.DoubleTreeSuffix) || it.CurrentKey.EndsWith(Constants.IndexWriter.LongTreeSuffix))
                        continue;

                    fieldsInIndex.Add(it.CurrentKey.ToString());
                } while (it.MoveNext());
            }
        }

        return fieldsInIndex;
    }

    public FieldIndexingMode GetFieldIndexingModeForDynamic(Slice name)
    {
        _persistedDynamicTreeAnalyzer ??= _transaction.ReadTree(Constants.IndexWriter.DynamicFieldsAnalyzersSlice);
        if (_persistedDynamicTreeAnalyzer == null || _persistedDynamicTreeAnalyzer.TryRead(name, out var reader) == false)
            return FieldIndexingMode.Normal;

        return (FieldIndexingMode)reader.Read<byte>();
    }

    public FieldMetadata GetFieldMetadata(string fieldName, FieldIndexingMode mode = FieldIndexingMode.Normal)
    {
        var handler = Slice.From(Allocator, fieldName, ByteStringType.Immutable, out var fieldNameSlice);
        if (_fieldMapping.TryGetByFieldName(fieldNameSlice, out var binding))
        {
            handler.Dispose();
            return binding.Metadata;
        }
        
        Slice.From(Allocator, $"{fieldName}-C", ByteStringType.Immutable, out var fieldTermTotalSumField);

        return FieldMetadata.Build(fieldNameSlice, fieldTermTotalSumField, Constants.IndexWriter.DynamicField, mode, mode switch
        {
            FieldIndexingMode.Search => _fieldMapping.SearchAnalyzer(fieldName),
            FieldIndexingMode.Exact => _fieldMapping.ExactAnalyzer(fieldName),
            FieldIndexingMode.Normal => _fieldMapping.DefaultAnalyzer,
            _ => null,
        });
    }

    internal FixedSizeTree GetDocumentBoostTree()
    {
        return _transaction.FixedTreeFor(Constants.DocumentBoostSlice, sizeof(float));
    }

    internal void BoostDocuments(Span<long> matches, Span<float> scores, bool sortedById)
    {
        var tree = GetDocumentBoostTree();
        if (tree.NumberOfEntries == 0 || matches.IsEmpty)
            return;

        Debug.Assert(sortedById == false || IsSortedById(matches), "Matches flagged as sorted by id are not sorted by id.");

        if (tree.NumberOfEntries > (long)matches.Length * DocumentBoostLookupRatio || sortedById == false)
        {
            for (var i = 0; i < matches.Length; i++)
            {
                var boost = (float*)tree.ReadPtr(matches[i], out _);
                if (boost != null)
                    scores[i] *= *boost;
            }

            return;
        }

        using var iterator = tree.Iterate();
        if (iterator.Seek(matches[0]) == false)
            return;

        var position = 0;
        do
        {
            position = Bm25Relevance.FindLowerBound(matches, position, iterator.CurrentKey, gallop: true);
            if (position == matches.Length)
                return;

            if (matches[position] == iterator.CurrentKey)
                scores[position] *= *(float*)iterator.ValuePtr(out _);
        } while (iterator.MoveNext());

        static bool IsSortedById(Span<long> matches)
        {
            for (var i = 1; i < matches.Length; i++)
            {
                if (matches[i - 1] > matches[i])
                    return false;
            }

            return true;
        }
    }


    public FieldMetadata FieldMetadataBuilder(string fieldName, int fieldId = Constants.IndexSearcher.NonAnalyzer, Analyzer analyzer = null,
        FieldIndexingMode fieldIndexingMode = default, bool hasBoost = false)
    {
        Slice.From(Allocator, fieldName, ByteStringType.Immutable, out var fieldNameAsSlice);
        Slice sumName = default;
        if (hasBoost)
            Slice.From(Allocator, $"{fieldName}-C", ByteStringType.Immutable, out sumName);
        
        return FieldMetadata.Build(fieldNameAsSlice, sumName, fieldId, fieldIndexingMode, analyzer, hasBoost);
    }

    public Slice GetDynamicFieldName(string fieldName)
    {
        _dynamicFieldNameMapping ??= new();
        if (_dynamicFieldNameMapping.TryGetValue(fieldName, out var sliceFieldName) == false)
        {
            Slice.From(Allocator, fieldName, ByteStringType.Immutable, out sliceFieldName);
            _dynamicFieldNameMapping.Add(fieldName, sliceFieldName);
        }

        return sliceFieldName;
    }

    public TermsReader TermsReaderFor(string name)
    {
        using (Slice.From(Allocator, name, ByteStringType.Immutable, out var nameSlice))
        {
            return TermsReaderFor(nameSlice);
        }
    }
    
    public TermsReader TermsReaderFor(Slice name)
    {
        if (_entriesToTermsTree == null)
            return default;
        return new TermsReader(_transaction.LowLevelTransaction, _entriesToTermsTree, name);
    }
    
    public SpatialReader SpatialReader(Slice name)
    {
        _entriesToSpatialTree ??= _transaction.ReadTree(Constants.IndexWriter.EntriesToSpatialSlice);

        if (_entriesToSpatialTree == null)
            return default;
        
        return new SpatialReader(_transaction.LowLevelTransaction, _entriesToSpatialTree, name);
    }
 
    public Lookup<Int64LookupKey> EntriesToTermsReader(Slice name)
    {
        return _entriesToTermsTree != null && _entriesToTermsTree.TryGetLookupFor<Int64LookupKey>(name, out var lookup) ? lookup : null;
    }

    public Lookup<Int64LookupKey> EntriesToTermsMaxReader(Slice name)
    {
        _entriesToTermsMaxTree ??= _transaction.ReadTree(Constants.IndexWriter.EntriesToTermsMaxSlice);
        return _entriesToTermsMaxTree != null && _entriesToTermsMaxTree.TryGetLookupFor<Int64LookupKey>(name, out var lookup) ? lookup : null;
    }

    
    /// <summary>
    /// Returns a shared SearchState for the given vector field, creating one if needed.
    /// The SearchState is cached per field name and disposed when the IndexSearcher is disposed.
    /// This lets multiple vector search operations against the same field share loaded
    /// node topology and vector pointers. The distance cache is keyed by the query vector
    /// (see <see cref="Hnsw.SearchState.OnQueryVector"/>): sub-searches with distinct vectors
    /// see independent caches, while same-vector re-entry (e.g. eF re-expansion in filtered
    /// search) keeps its cached distances.
    /// </summary>
    internal Hnsw.SearchState GetOrCreateVectorSearchState(Slice fieldName)
    {
        _vectorSearchStateCache ??= new(SliceComparer.Instance);
        ref var state = ref CollectionsMarshal.GetValueRefOrAddDefault(_vectorSearchStateCache, fieldName, out bool exists);
        if (exists == false)
        {
            // Look for a shared HnswIndexCache for this field
            HnswIndexCache nodeCache = null;
            _vectorNodeCaches?.TryGetValue(fieldName, out nodeCache);
            state = new Hnsw.SearchState(_transaction.LowLevelTransaction, fieldName, nodeCache);
        }
        return state;
    }

    /// <summary>
    /// Attach a per-field dictionary of HNSW node caches to this IndexSearcher. Each
    /// SearchState created by <see cref="GetOrCreateVectorSearchState"/> looks up its field's
    /// cache here and uses it for node lookups instead of reading them through Voron.
    /// The dictionary is read by query code only and must not be mutated while the
    /// IndexSearcher is alive.
    /// </summary>
    public void AttachVectorNodeCaches(IReadOnlyDictionary<Slice, HnswIndexCache> caches)
    {
        _vectorNodeCaches = caches;
    }

    public void AttachTransactionCache(IReadOnlyDictionary<Slice, HnswIndexCache> vectorNodeCaches, HashSet<string> fieldsWithMultipleTerms)
    {
        _vectorNodeCaches = vectorNodeCaches;
        _fieldsWithMultipleTerms = fieldsWithMultipleTerms;
    }

    public void Dispose()
    {
        if (_sharedEntryReaderKey != null)
            _transaction.LowLevelTransaction.ReleaseCompactKey(ref _sharedEntryReaderKey);

        if (_vectorSearchStateCache != null)
        {
            foreach (var kvp in _vectorSearchStateCache)
                kvp.Value.Dispose();
            _vectorSearchStateCache = null;
        }

        if (_ownsTransaction)
            _transaction?.Dispose();

        if (_ownsIndexMapping)
            _fieldMapping?.Dispose();
    }

    // this is meant for debugging / tests only
    public Slice GetFirstIndexedFiledName() => _fieldMapping.GetFirstField().FieldName;

    public bool HasMultipleTermsInField(string fieldName)
    {
        if (AssumeMultipleTermsInEveryField)
            return true;

        if (_fieldsWithMultipleTerms is { } snapshot)
            return snapshot.Contains(fieldName);

        if (_fieldMapping.TryGetByFieldName(fieldName, out var binding)) // prefer interned slice over allocation
            return HasMultipleTermsInField(binding.Metadata.FieldName);

        using var _ = Slice.From(Allocator, fieldName, out var slice); // probably dynamic field, have to allocate
        return HasMultipleTermsInField(slice);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool HasMultipleTermsInField(in FieldMetadata fieldMetadata)
    {
        return HasMultipleTermsInField(fieldMetadata.FieldName);
    }

    //TODO PERFORMANCE
    private Dictionary<Slice, bool> _hasMultipleTermsInFieldCache;
    private bool HasMultipleTermsInField(Slice fieldName)
    {
        if (AssumeMultipleTermsInEveryField)
            return true;

        if (_multipleTermsInField is null)
            return false;

        _hasMultipleTermsInFieldCache ??= new(SliceComparer.Instance);

        ref var field = ref CollectionsMarshal.GetValueRefOrAddDefault(_hasMultipleTermsInFieldCache, fieldName, out bool exists);
        
        if (exists)
            return field;

        exists = _multipleTermsInField.Exists(fieldName);
        _hasMultipleTermsInFieldCache[fieldName] = exists;
        
        return exists;
    }
    
    public bool HasAnyNonExistingEntries(in FieldMetadata field)
    {
        if (TryGetPostingListForNonExisting(field.FieldName, out long postingListId, out _) == false)
            return false;
        return NumberOfDocumentsUnderSpecificTerm(postingListId) > 0;
    }

    /// <summary>Exact O(1) count of documents where <paramref name="field"/> exists (including explicit nulls), -1 for a spatial field, which keeps no entries-to-terms rows.</summary>
    public long NumberOfEntriesForExists(in FieldMetadata field)
    {
        if (_fieldMapping.TryGetByFieldId(field.FieldId, out var binding) && binding.HasSpatial)
            return -1;

        long nonExisting = 0;
        if (TryGetPostingListForNonExisting(field.FieldName, out long postingListId, out _))
            nonExisting = NumberOfDocumentsUnderSpecificTerm(postingListId);
        return (EntriesToTermsReader(field.FieldName)?.NumberOfEntries ?? 0) - nonExisting;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryGetPostingListForNonExisting(in FieldMetadata field, out long postingListId) => TryGetPostingListForNonExisting(field.FieldName, out postingListId, out _);
    
    internal bool TryGetPostingListForNonExisting(Slice name, out long postingListId, out long termContainerId)
    {
        InitNonExistingPostingList();
        var result = _nonExistingPostingListsTree?.ReadStructure<(long PostingListId, long TermContainerId)>(name);
        if (result == null)
        {
            postingListId = -1;
            termContainerId = -1;
            return false;
        }
        postingListId = result.Value.PostingListId;
        termContainerId = result.Value.TermContainerId;
        return true;
    }
    
    private void InitNonExistingPostingList()
    {
        if (_nonExistingPostingListsTreeLoaded == false)
        {
            _nonExistingPostingListsTreeLoaded = true;
            _nonExistingPostingListsTree = _transaction.ReadTree(Constants.IndexWriter.NonExistingPostingLists);
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public bool TryGetPostingListForNull(in FieldMetadata field, out long postingListId) => TryGetPostingListForNull(field.FieldName, out postingListId, out _);
    
    internal bool TryGetPostingListForNull(Slice name, out long postingListId, out long termContainerId)
    {
        InitNullPostingList();
        var result = _nullPostingListsTree?.ReadStructure<(long PostingListId, long TermContainerId)>(name);
        if (result == null)
        {
            postingListId = -1;
            termContainerId = -1;
            return false;
        }
        
        postingListId = result.Value.PostingListId;
        termContainerId = result.Value.TermContainerId;
        return true;
    }

    private void InitNullPostingList()
    {
        if (_nullPostingListsTreeLoaded == false)
        {
            _nullPostingListsTreeLoaded = true;
            _nullPostingListsTree = _transaction.ReadTree(Constants.IndexWriter.NullPostingLists);
        }
    }


    public void InitializeSpecialTermsMarkers()
    {
        if (_nullTermsMarkersLoaded == false)
        {
            _nullTermsMarkersLoaded = true;
            
            InitNullPostingList();
            LoadSpecialTermMarkers(_nullPostingListsTree, out _nullTermsMarkers);
        }

        if (_nonExistingTermsMarkersLoaded == false)
        {
            _nonExistingTermsMarkersLoaded = true;
            
            InitNonExistingPostingList();
            LoadSpecialTermMarkers(_nonExistingPostingListsTree, out _nonExistingTermsMarkers);
        }

        if (_vectorFieldsMarkers == null)
        {
            if (_metadataTree != null && _metadataTree.TryRead(Constants.IndexWriter.VectorFieldsRootPagesSlice, out var reader))
                _vectorFieldsMarkers = reader.ToUnmanagedSpan<long>().ToSpan().ToArray();
            else
                _vectorFieldsMarkers = [];
        }
    }

    public bool IsVectorField(string fieldName)
    {
        using var _ = Slice.From(Allocator, fieldName, out var fieldNameAsSlice);
        var exists = TryGetRootPageByFieldName(fieldNameAsSlice, out var fieldRootPage);
        
        if (_vectorFieldsMarkers is null)
            InitializeSpecialTermsMarkers();

        if (_vectorFieldsMarkers.AsSpan().Contains(fieldRootPage) == false)
        {
            return false;
        }

        return true;
    }
    
    public bool TryGetVectorsOfField(string fieldName, out Hnsw.IndexedVectorsRetriever retriever)
    {
        if (IsVectorField(fieldName) == false)
        {
            retriever = null;
            return false;
        }
        
        retriever = new Hnsw.IndexedVectorsRetriever(_transaction.LowLevelTransaction, fieldName);
        return true;
    }
    
    public static void LoadSpecialTermMarkers(Tree postingList, out HashSet<long> termsMarkers)
    {
        termsMarkers = new HashSet<long>();
        
        // In case when posting list does not exist, we will return an empty hashset to prevent NRE.
        if (postingList is null)
            return;
        
        using (var it = postingList.Iterate(prefetch: false))
        {
            if (it.Seek(Slices.BeforeAllKeys))
            {
                do
                {
                    (_, long termId) = it.CreateReaderForCurrent().Read<(long, long)>();
                    termsMarkers.Add(termId);
                } while (it.MoveNext());
            }
        }
    }

    internal bool TryGetRootPageByFieldName(Slice fieldName, out long rootPage)
    {
        if (_fieldsTree == null || _fieldsTree.TryRead(fieldName, out var reader) == false)
        {
            rootPage = -1;
            return false;
        }
         
        var state = (LookupState*)reader.Base;
        Debug.Assert(state->RootObjectType is RootObjectType.Lookup, "state->RootObjectType is RootObjectType.Lookup");
        rootPage = state->RootPage;
        return true;
    }
    
    private Dictionary<long, Slice> _pageToField;
    public Dictionary<long, Slice> GetIndexedFieldNamesByRootPage()
    {
        if (_pageToField != null) return _pageToField;
        var pageToField = new Dictionary<long, Slice>();
        var it = _fieldsTree.Iterate(prefetch: false);
        if (it.Seek(Slices.BeforeAllKeys))
        {
            do
            {
                var state = (LookupState*)it.CreateReaderForCurrent().Base;
                if (state->RootObjectType == RootObjectType.Lookup)
                {
                    pageToField.Add(state->RootPage, it.CurrentKey.Clone(Allocator));
                }
            } while (it.MoveNext());
        }

        _pageToField = pageToField;
        return _pageToField;
    }
}

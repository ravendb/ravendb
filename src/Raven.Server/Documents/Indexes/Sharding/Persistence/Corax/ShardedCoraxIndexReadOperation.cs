using System;
using System.Text;
using Corax;
using Corax.Mappings;
using Corax.Querying;
using Corax.Querying.Matches.SortingMatches;
using Corax.Querying.Matches.SortingMatches.Meta;
using Corax.Utils;
using Corax.Utils.Spatial;
using Raven.Client.Documents.Indexes;
using Raven.Client.Exceptions.Sharding;
using Raven.Server.Config;
using Raven.Server.Documents.Indexes.Persistence.Corax;
using Raven.Server.Documents.Queries;
using Raven.Server.Documents.Queries.AST;
using Raven.Server.Documents.Sharding.Queries;
using Raven.Server.ServerWide.Context;
using Raven.Server.Utils;
using Sparrow.Logging;
using Sparrow.Server;
using Sparrow.Server.Logging;
using Sparrow.Threading;
using Sparrow.Utils;
using Voron;
using Voron.Data.CompactTrees;
using Voron.Data.Containers;
using Voron.Impl;

namespace Raven.Server.Documents.Indexes.Sharding.Persistence.Corax;

public sealed class ShardedCoraxIndexReadOperation : CoraxIndexReadOperation
{
    public override bool IsSharded => true;

    private SortKeyReader?[] _orderByKeys;

    public ShardedCoraxIndexReadOperation(Index index, RavenLogger logger, Transaction readTransaction, QueryBuilderFactories queryBuilderFactories,
        IndexFieldsMapping fieldsMapping, IndexQueryServerSide query) : base(index, logger, readTransaction, queryBuilderFactories, fieldsMapping, query)
    {
    }

    protected override QueryResult CreateQueryResult<TDistinct, THasProjection, THighlighting>(ref IdentityTracker<TDistinct> tracker, Document document,
        IndexQueryServerSide query,
        DocumentsOperationContext documentsContext, ref EntryTermsReader entryReader, long indexEntryId, FieldsToFetch highlightingFields, OrderMetadata[] orderByFields, 
        ref THighlighting highlightings, Reference<long> skippedResults,
        ref THasProjection hasProjections,
        ref bool markedAsSkipped)
    {
        var result = base.CreateQueryResult(ref tracker, document, query, documentsContext, ref entryReader, indexEntryId, highlightingFields, orderByFields, ref highlightings, skippedResults, ref hasProjections, ref markedAsSkipped);
        if (result.Result == null || query.ReturnOptions == null) 
            return result;

        if (query.ReturnOptions.AddOrderByFieldsMetadata && _index.Type.IsMapReduce() == false)
        {
            // for a map-reduce index the returned results already have fields that are used for sorting
            result.Result = AddOrderByFields(result.Result, query, ref entryReader, indexEntryId, orderByFields);
        }

        if (query.ReturnOptions.AddDataHashMetadata) 
            result.Result = result.Result.EnsureDataHashInQueryResultMetadata();

        return result;
    }

    private ShardedQueryResultDocument AddOrderByFields(Document queryResult, IndexQueryServerSide query, ref EntryTermsReader reader, long indexEntryId, OrderMetadata[] orderByFields)
    {
        var result = ShardedQueryResultDocument.From(queryResult);

        if (query.Metadata.OrderBy is null || orderByFields is null)
            return result;

        var currentCoraxOrderIndex = 0;

        // Number of order by fields in Corax index can be smaller than in query metadata
        // because we don't create OrderMetadata for fields with zero indexed terms
        for (int i = 0; i < query.Metadata.OrderBy.Length && currentCoraxOrderIndex < orderByFields.Length; i++)
        {
            var orderByField = query.Metadata.OrderBy[i];

            if (orderByField.OrderingType == OrderByFieldType.Random)
                break; // we order by random when merging results from shards

            if (orderByField.OrderingType == OrderByFieldType.Score)
            {
                if (query.Metadata.HasVectorSearch)
                {
                    currentCoraxOrderIndex++;
                    continue;
                }

                DevelopmentHelper.ShardingToDo(DevelopmentHelper.TeamMember.Arek, DevelopmentHelper.Severity.Normal, "RavenDB-13927 Order by score");
                throw new NotSupportedInShardingException("Ordering by score is not supported in sharding");
            }

            var orderByFieldMetadata = orderByFields[currentCoraxOrderIndex];

            using (var byteStringContext = new ByteStringContext(SharedMultipleUseFlag.None))
            {
                Slice.From(byteStringContext, orderByField.Name.Value, ByteStringType.Immutable, out var orderByFieldNameSlice);
                
                if (SliceComparer.Compare(orderByFieldMetadata.Field.FieldName, orderByFieldNameSlice) != 0)
                    continue;
            }
                
            if (orderByFieldMetadata.Ascending != orderByField.Ascending)
                continue;

            if (IsSameOrderType(orderByFieldMetadata.FieldType, orderByField.OrderingType) == false)
                continue;

            currentCoraxOrderIndex++;
            
            // the shard sorted by the same keys, so the merge of the shards keeps each shard's order
            switch (orderByField.OrderingType)
            {
                case OrderByFieldType.Long:
                    result.AddLongOrderByField(TryReadSortKey(orderByFields, currentCoraxOrderIndex - 1, MatchCompareFieldType.Integer, indexEntryId, out long l) ? l : null);
                    break;
                case OrderByFieldType.Double:
                    result.AddDoubleOrderByField(TryReadSortKey(orderByFields, currentCoraxOrderIndex - 1, MatchCompareFieldType.Floating, indexEntryId, out long d) ? BitConverter.Int64BitsToDouble(d) : null);
                    break;
                case OrderByFieldType.Distance:
                {
                    reader.Reset();
                    long fieldRootPage = IndexSearcher.FieldCache.GetLookupRootPage(orderByFieldMetadata.Field.FieldName);
                    double? m = null;
                    while (reader.FindNextSpatial(fieldRootPage))
                    {
                        if (reader.IsNull || reader.IsNonExisting)
                            continue;
                        var coordinates = (reader.Latitude, reader.Longitude);
                        var distance = SpatialUtils.GetGeoDistance(in coordinates, (orderByFieldMetadata.Point.X, orderByFieldMetadata.Point.Y), orderByFieldMetadata.Round, orderByFieldMetadata.Units);
                        m = m.HasValue ? double.Min(m.Value, distance) : distance;
                    }

                    result.AddDoubleOrderByField(m);
                    break;
                }
                default:
                {
                    result.AddStringOrderByField(TryReadSortKey(orderByFields, currentCoraxOrderIndex - 1, MatchCompareFieldType.Sequence, indexEntryId, out long termId) ? GetTerm(termId) : null);
                    break;
                }
            }
        }

        return result;
    }

    private bool TryReadSortKey(OrderMetadata[] orderByFields, int orderIndex, MatchCompareFieldType fieldType, long entryId, out long key)
    {
        var order = orderByFields[orderIndex];
        _orderByKeys ??= new SortKeyReader?[orderByFields.Length];
        SortKeyReader keys = _orderByKeys[orderIndex] ??= new SortKeyReader(IndexSearcher, order.Field, fieldType, order.Ascending,
            (order.NullsSortMode ?? _index.Configuration.NullsSortMode) == NullsSortMode.NullsSmallest);

        key = long.MinValue;
        if (keys.IsValid == false)
            return false;

        keys.Read(new ReadOnlySpan<long>(in entryId), new Span<long>(ref key), long.MinValue);
        // a term id is never long.MinValue, but a number can be (and -0.0 has its bits), so a number is missing only under both stand-ins
        if (key != long.MinValue || fieldType == MatchCompareFieldType.Sequence)
            return key != long.MinValue;

        keys.Read(new ReadOnlySpan<long>(in entryId), new Span<long>(ref key), long.MaxValue);
        return key != long.MaxValue;
    }

    private string GetTerm(long termId)
    {
        Container.Get(_lowLevelTransaction, new ContainerEntryId(termId), out var item);
        using var scope = new CompactKeyCacheScope(_lowLevelTransaction);
        TermsReader.Set(scope.Key, item, IndexSearcher.DictionaryId);
        // we are allocating managed string to make things easier, if this show up in profiling
        // we can do the comparisons using CompactKeys
        var term = Encoding.UTF8.GetString(scope.Key.Decoded());
        return term == Constants.EmptyString ? string.Empty : term;
    }

    private static bool IsSameOrderType(MatchCompareFieldType coraxOrderField, OrderByFieldType queryOrderField)
    {
        bool result = (coraxOrderField, queryOrderField) switch
        {
            (MatchCompareFieldType.Random, OrderByFieldType.Random) => true,
            (MatchCompareFieldType.Alphanumeric, OrderByFieldType.AlphaNumeric) => true,
            (MatchCompareFieldType.Score, OrderByFieldType.Score) => true,
            (MatchCompareFieldType.Integer, OrderByFieldType.Long) => true,
            (MatchCompareFieldType.Floating, OrderByFieldType.Double) => true,
            (MatchCompareFieldType.Spatial, OrderByFieldType.Distance) => true,
            (MatchCompareFieldType.Sequence, OrderByFieldType.String) => true,
            (MatchCompareFieldType.Sequence, OrderByFieldType.Implicit) => true,
            (MatchCompareFieldType.Integer, OrderByFieldType.Implicit) => true,
            _ => false
        };

        return result;
    }

    internal override void AssertCanOrderByScoreAutomaticallyWhenBoostingOrVectorSearchIsInvolved(bool hasVectorSearch)
    {
        if(hasVectorSearch) return;
        throw new NotSupportedInShardingException(
            $"Ordering by score is not supported in sharding. You received this exception because your index has boosting, and we attempted to sort the results since the configuration `{RavenConfiguration.GetKey(i => i.Indexing.OrderByScoreAutomaticallyWhenBoostingIsInvolved)}` is enabled or, when you used `vector.search` method in the query when having `{RavenConfiguration.GetKey(i => i.Indexing.CoraxVectorSearchOrderByScoreAutomatically)}` enabled.");
    }
}

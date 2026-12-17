using System;
using System.Runtime.CompilerServices;
using Corax.Mappings;
using Corax.Querying.Matches.SortingMatches.Meta;
using Corax.Utils;
using Voron;
using Voron.Data.Lookups;

namespace Corax.Querying.Matches.SortingMatches;

/// <summary>
/// Reads the sort key of entries (RavenDB-28293): the smallest value ascending, the largest descending, and missing for an entry without a value
/// or holding null when nulls come first. That is where a walk of the field in the sort direction meets the entry first.
/// </summary>
public readonly struct SortKeyReader
{
    private readonly IndexSearcher _searcher;
    private readonly Lookup<Int64LookupKey> _min, _max;
    private readonly long _absentMax;
    private readonly long _nullTermId, _nonExistingTermId;
    private readonly long _nullPostingListId, _nonExistingPostingListId;

    public SortKeyReader(IndexSearcher searcher, in FieldMetadata field, MatchCompareFieldType fieldType, bool ascending, bool nullIsSmallest)
    {
        _searcher = searcher;

        Slice rowName = field.FieldName;
        if (fieldType == MatchCompareFieldType.Integer)
            IndexFieldsMappingBuilder.GetFieldNameForLongs(searcher.Allocator, field.FieldName, out rowName);
        else if (fieldType == MatchCompareFieldType.Floating)
            IndexFieldsMappingBuilder.GetFieldNameForDoubles(searcher.Allocator, field.FieldName, out rowName);

        _min = searcher.EntriesToTermsReader(rowName);
        _max = ascending ? null : searcher.EntriesToTermsMaxReader(rowName);
        // a max row is the largest of two or more distinct values, so it is never the smallest value of its type
        _absentMax = fieldType == MatchCompareFieldType.Floating ? BitConverter.DoubleToInt64Bits(double.NaN) : long.MinValue;

        searcher.TryGetPostingListForNull(field.FieldName, out long nullPostingListId, out long nullTermId);
        searcher.TryGetPostingListForNonExisting(field.FieldName, out long nonExistingPostingListId, out long nonExistingTermId);

        bool isText = fieldType is not (MatchCompareFieldType.Integer or MatchCompareFieldType.Floating);
        _nullTermId = isText ? nullTermId : SortingHelpers.InvalidTermId;
        _nonExistingTermId = isText ? nonExistingTermId : SortingHelpers.InvalidTermId;

        // only an entry holding several values can have a value and a null marker at once
        bool overrideNulls = ascending == nullIsSmallest && searcher.HasMultipleTermsInField(field);
        _nullPostingListId = overrideNulls ? nullPostingListId : -1;
        _nonExistingPostingListId = overrideNulls ? nonExistingPostingListId : -1;
    }

    private const int ReadChunkSize = 16 * 1024;

    public bool IsValid => _min != null;

    public void Read(ReadOnlySpan<long> sortedIds, Span<long> keys, long missing)
    {
        keys = keys[..sortedIds.Length];
        if (_max == null)
        {
            ReadMin(sortedIds, keys, missing);
        }
        else
        {
            bool maxFirst = _max.NumberOfEntries * 2 > _min.NumberOfEntries; // most entries have a max row
            // fixed chunks bound the scratch memory of a descending read, however many entries are sorted
            int size = Math.Min(sortedIds.Length, ReadChunkSize);
            using var _ = _searcher.Allocator.Allocate(maxFirst ? 2 * size : size, out Span<long> scratch);
            for (int start = 0; start < sortedIds.Length; start += size)
            {
                int length = Math.Min(size, sortedIds.Length - start);
                if (maxFirst)
                    ReadMaxThenMin(sortedIds.Slice(start, length), keys.Slice(start, length), missing, scratch[size..], scratch[..size]);
                else
                    ReadMinThenMax(sortedIds.Slice(start, length), keys.Slice(start, length), missing, scratch);
            }
        }

        if (_nullPostingListId != -1)
            SetMissingForEntriesIn(_nullPostingListId, sortedIds, keys, missing);
        if (_nonExistingPostingListId != -1)
            SetMissingForEntriesIn(_nonExistingPostingListId, sortedIds, keys, missing);
    }

    private void ReadMin(ReadOnlySpan<long> sortedIds, Span<long> keys, long missing)
    {
        _min.GetFor(sortedIds, keys, missing);
        SortingHelpers.ReplaceNullAndNonExistingTermIds(keys, _nonExistingTermId, _nullTermId, missing);
    }

    private void ReadMinThenMax(ReadOnlySpan<long> sortedIds, Span<long> keys, long missing, Span<long> maxKeys)
    {
        ReadMin(sortedIds, keys, missing);

        _max.GetFor(sortedIds, maxKeys, _absentMax);
        for (int i = 0; i < keys.Length; i++)
        {
            if (maxKeys[i] != _absentMax)
                keys[i] = maxKeys[i];
        }
    }

    // an entry with a max row has its key there, so the min row is read only for the entries without one
    private void ReadMaxThenMin(ReadOnlySpan<long> sortedIds, Span<long> keys, long missing, Span<long> minIds, Span<long> minKeys)
    {
        _max.GetFor(sortedIds, keys, _absentMax);

        int count = 0;
        for (int i = 0; i < keys.Length; i++)
        {
            if (keys[i] == _absentMax)
                minIds[count++] = sortedIds[i];
        }

        if (count == 0)
            return;

        ReadMin(minIds[..count], minKeys[..count], missing);
        for (int i = 0, j = 0; j < count; i++)
        {
            if (keys[i] == _absentMax)
                keys[i] = minKeys[j++];
        }
    }

    [SkipLocalsInit]
    private void SetMissingForEntriesIn(long postingListId, ReadOnlySpan<long> sortedIds, Span<long> keys, long missing)
    {
        using var postingList = _searcher.GetPostingList(postingListId);
        var it = postingList.Iterate();
        Span<long> buffer = stackalloc long[1024];
        int i = 0;
        // a seek skips the gaps between the ids but lands at the start of a leaf, so read on until the reads pass the id sought
        while (i < sortedIds.Length && it.Seek(EntryIdEncodings.PrepareIdForSeekInPostingList(sortedIds[i])))
        {
            long sought = sortedIds[i];
            int read;
            do
            {
                if (it.Fill(buffer, out read) == false)
                    return;
                EntryIdEncodings.DecodeAndDiscardFrequency(buffer, read);
                foreach (long id in buffer[..read])
                {
                    while (i < sortedIds.Length && sortedIds[i] < id)
                        i++;
                    if (i == sortedIds.Length)
                        return;
                    if (sortedIds[i] == id)
                        keys[i++] = missing;
                }
            } while (buffer[read - 1] < sought);
        }
    }
}

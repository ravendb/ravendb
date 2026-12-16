using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using Voron;
using Voron.Data.Lookups;

namespace Corax.Indexing;

public partial class IndexWriter
{
    /// <summary>
    /// The purpose of this class is to encapsulate entries-to-terms structures and processing. This is used to create mapping from Field -> EntryId -> TermId (used by sorting primitives).
    /// An entry's row holds its smallest value (or its null / non-existing marker when it has no value), and the max tree holds its largest value when it has two or more (RavenDB-28293).
    /// </summary>
    private class EntriesToTermsTracker
    {
        private readonly IndexWriter _writer;
        private readonly Dictionary<DocumentEntryId, Row> _rows = new();

        private struct Row
        {
            public long Min, Max;
            public bool HasMin, HasValue, Changed;
        }

        public EntriesToTermsTracker(IndexWriter writer)
        {
            _writer = writer;
        }

        /// <summary>
        /// Records the entries of a term. Terms come in ascending order, so an entry's first value is its smallest and its last value is its largest.
        /// </summary>
        public void InsertEntries(in EntriesModifications entries, long value)
        {
            foreach (var addition in entries.Additions.ToSpan())
                AddValue(addition.EntryId, value).Changed = true;
            foreach (var update in entries.Updates.ToSpan())
                AddValue(update.EntryId, value);
            foreach (var removal in entries.Removals.ToSpan())
                RowFor(removal.EntryId).Changed = true;
        }

        /// <summary>
        /// Records the entries of the null or non-existing term, which come before every value.
        /// </summary>
        public void InsertMarker(in EntriesModifications entries, long markerId)
        {
            foreach (var addition in entries.Additions.ToSpan())
            {
                ref var row = ref RowFor(addition.EntryId);
                if (row.HasMin == false)
                    row.Min = markerId;
                row.HasMin = row.Changed = true;
            }
            foreach (var removal in entries.Removals.ToSpan())
                RowFor(removal.EntryId).Changed = true;
        }

        private ref Row AddValue(DocumentEntryId entryId, long value)
        {
            ref var row = ref RowFor(entryId);
            if (row.HasValue == false)
                row.Min = value;
            row.Max = value;
            row.HasMin = row.HasValue = true;
            return ref row;
        }
        
        private ref Row RowFor(DocumentEntryId entryId) => ref CollectionsMarshal.GetValueRefOrAddDefault(_rows, entryId, out _);

        /// <summary>
        /// Clear all data structures used for preparing data for _entriesToTerms tree. 
        /// </summary>
        public void ClearEntriesForTerm()
        {
            _rows.Clear();
        }

        /// <summary>
        /// Writes the rows of the entries whose terms changed; an entry whose terms are all unchanged keeps its rows.
        /// </summary>
        public void CommitCurrentDataFor(Slice rowName)
        {
            var minLookup = _writer._entriesToTermsTree.LookupFor<Int64LookupKey>(rowName);

            if (_rows.Count == 0)
                return;

            using var idsScope = _writer._entriesAllocator.Allocate(_rows.Count, out Span<long> ids);
            using var rowsScope = _writer._entriesAllocator.Allocate(_rows.Count, out Span<Row> rows);
            int count = 0;
            bool needsMax = false;
            foreach (var (entryId, row) in _rows)
            {
                if (row.Changed == false)
                    continue;
                ids[count] = (long)entryId;
                rows[count++] = row;
                needsMax |= row.HasValue && row.Max != row.Min;
            }

            if (count == 0)
                return;

            ids[..count].Sort(rows[..count]);

            minLookup.InitializeCursorState();
            for (int i = 0; i < count; i++)
                WriteRow(minLookup, ids[i], rows[i].HasMin, rows[i].Min);

            // without a max row to write, only an existing lookup can hold rows to remove, and opening a missing one creates it
            if (needsMax == false && _writer._transaction.ReadTree(Constants.IndexWriter.EntriesToTermsMaxSlice)?.Read(rowName) == null)
                return;

            var maxLookup = _writer._transaction.CreateTree(Constants.IndexWriter.EntriesToTermsMaxSlice).LookupFor<Int64LookupKey>(rowName);
            maxLookup.InitializeCursorState();
            for (int i = 0; i < count; i++)
                WriteRow(maxLookup, ids[i], rows[i].HasValue && rows[i].Max != rows[i].Min, rows[i].Max);
        }

        private static void WriteRow(Lookup<Int64LookupKey> lookup, long entryId, bool has, long value)
        {
            Int64LookupKey key = entryId;
            bool found = lookup.TryGetNextValue(ref key, out long old);
            if (has && (found == false || old != value))
                lookup.AddOrSetAfterGetNext(ref key, value);
            else if (has == false && found)
                lookup.TryRemoveExistingValue(ref key, out _);
        }
    }
}

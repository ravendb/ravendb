using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Corax.Querying.Matches.Meta;
using Voron.Data.Lookups;
using Voron.Impl;

namespace Corax.Querying.Matches
{
    [DebuggerDisplay("{DebugView,nq}")]
    public struct AllEntriesMatch : IQueryMatch
    {
        private readonly long _count;
        private Lookup<Int64LookupKey>.ForwardIterator _entriesPagesIt;


        public AllEntriesMatch(IndexSearcher searcher, Transaction tx)
        {
            // the index's entry counter can drift, the lookup holds exactly the entries we read
            if (searcher.NumberOfEntries == 0 ||
                tx.TryGetLookupFor<Int64LookupKey>(Constants.IndexWriter.EntryIdToLocationSlice, out var entriesToLocation) == false ||
                entriesToLocation.NumberOfEntries == 0)
            {
                _count = 0;
                _entriesPagesIt = new Lookup<Int64LookupKey>.ForwardIterator();
                return;
            }

            _count = entriesToLocation.NumberOfEntries;
            _entriesPagesIt = entriesToLocation.Iterate();
            _entriesPagesIt.Reset();
        }

        public bool IsBoosting => false;
        public long Count => _count;

        public int Fill(Span<long> matches)
        {
            return _entriesPagesIt.FillKeys(matches);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Score(Span<long> matches, Span<float> scores, float boostFactor)
        {
            //there is no sense to add anything here because this would add same value to all items in collection.
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void ScoreSorted(Span<long> matches, Span<float> scores, float boostFactor)
        {
            //no-op, same as Score: a constant added to every entry does not change ordering.
        }

        public QueryInspectionNode Inspect()
        {
            return new QueryInspectionNode(nameof(AllEntriesMatch),
                parameters: new Dictionary<string, string>()
                {
                    { Constants.QueryInspectionNode.IsBoosting, IsBoosting.ToString() },
                    { Constants.QueryInspectionNode.Count, Count.ToString()},
                });
        }

        string DebugView => Inspect().ToString();
    }
}

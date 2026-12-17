using System;
using System.Buffers;
using System.Runtime.CompilerServices;
using Sparrow;
using Sparrow.Server;
using Voron;
using Voron.Data.Lookups;

namespace Corax
{
    public static class Constants
    {
        public const string BeforeAllKeys = "BeforeAllKeys-a8e5f221-613e-4eae-9962-2689e7c44506";
        public const string AfterAllKeys = "AfterAllKeys-3622a0bb-1cf4-4200-b830-5e937d57ac99";
        
        public static readonly string NullValue = Encodings.Utf8.GetString(NullValueSpan);
        public static readonly ReadOnlyMemory<char> NullValueCharSpan = new(Constants.NullValue.ToCharArray());
        public static ReadOnlySpan<byte> NullValueSpan => new[] { (byte)0 };
        
        public const string EmptyString = "\u0003";
        public static readonly ReadOnlyMemory<char> EmptyStringCharSpan = new(Constants.EmptyString.ToCharArray());
        public static ReadOnlySpan<byte> EmptyStringByteSpan => "\u0003"u8;

        private const string NonExistingValue = "\u0001";
        
        public static ReadOnlySpan<byte> PhraseQuerySuffix => "__PQ"u8; 
        public const string PhraseQuerySuffixAsStr = "__PQ"; 
        
        public const string IndexMetadata = "@index_metadata";
        public const string IndexTimeFields = "@index_time_fields";
        public const string DocumentBoost = "@document_boost";
        public const string ProjectionNullValue = "NULL_VALUE";
        public const string ProjectionEmptyString = "EMPTY_STRING";
        public const string JsonValue = "JSON_VALUE";

        public static readonly Slice NullValueSlice, ProjectionNullValueSlice, EmptyStringSlice, IndexMetadataSlice, DocumentBoostSlice, IndexTimeFieldsSlice, NonExistingValueSlice, ProjectionEmptyStringSlice;

        static Constants()
        {
            using (StorageEnvironment.GetStaticContext(out var ctx))
            {
                Slice.From(ctx, ProjectionNullValue, ByteStringType.Immutable, out ProjectionNullValueSlice);
                Slice.From(ctx, ProjectionEmptyString, ByteStringType.Immutable, out ProjectionEmptyStringSlice);
                Slice.From(ctx, NullValue, ByteStringType.Immutable, out NullValueSlice);
                Slice.From(ctx, EmptyString, ByteStringType.Immutable, out EmptyStringSlice);
                Slice.From(ctx, IndexMetadata, ByteStringType.Immutable, out IndexMetadataSlice);
                Slice.From(ctx, DocumentBoost, ByteStringType.Immutable, out DocumentBoostSlice);
                Slice.From(ctx, IndexTimeFields, ByteStringType.Immutable, out IndexTimeFieldsSlice);
                Slice.From(ctx, NonExistingValue, ByteStringType.Immutable, out NonExistingValueSlice);
            }
        }
        
        public static class Terms
        {
            public const int MaxLength = 512;
        }

        public static class Boosting
        {
            public static float ScoreEpsilon = 1e-8F;
        }

        public static class IndexSearcher
        {
            public const int InvalidId = -1;
            public const int TakeAll = -1;
            public const int NonAnalyzer = -1;
        }

        public static class IndexedField
        {
            public const long Invalid = -1L;
        }
        
        public static class IndexWriter
        {
            public static ReadOnlySpan<byte> DoubleTreeSuffix => "-D"u8;

            public static ReadOnlySpan<byte> LongTreeSuffix => "-L"u8;

            public static readonly Slice LargePostingListsSetSlice = Voron.Global.Constants.PostingList.PostingListRegister, PostingListsSlice,  EntryIdToLocationSlice, LastEntryIdSlice, 
                StoredFieldsSlice, EntriesTermsContainerSlice, FieldsSlice, EntriesToSpatialSlice, EntriesToTermsSlice, EntriesToTermsMaxSlice,
                DynamicFieldsAnalyzersSlice, NumberOfTermsInIndex, MultipleTermsInField, NullPostingLists, NonExistingPostingLists, VectorFieldsRootPagesSlice, PaginationBasedOnEntryIdSupportStatus;

            public const int DynamicField = -2;

            public const int PrimaryKeyFieldId = 0;

            public const string SuggestionsTreePrefix = "__Suggestion_";

            public const int TermFrequencyShift = 8;

            public const int FrequencyTermFreeSpace = 0b1111_1111;
            public const int MaxSizeOfTermVectorList = int.MaxValue >> 1;
            
            public const int InvalidPageId = -1;

            /// <summary>
            /// Sentinel value used to mark dictionary entries as "in-progress" during atomic Dictionary+Storage updates.
            /// If Storage.AddByRef throws, the dictionary entry remains at this value, allowing retry on next access.
            /// See RavenDB-25907.
            /// </summary>
            public const int InvalidStorageIndex = -1;

            internal const long UninitializedFieldRootPage = -1L;

            public static class Hnsw
            {
                public const int TreeExists = -1;
            }
            
            static IndexWriter()
            {
                using (StorageEnvironment.GetStaticContext(out var ctx))
                {
                    Slice.From(ctx, "Fields", ByteStringType.Immutable, out FieldsSlice);
                    Slice.From(ctx, "PostingLists", ByteStringType.Immutable, out PostingListsSlice);
                    Slice.From(ctx, "StoredFields", ByteStringType.Immutable, out StoredFieldsSlice);
                    Slice.From(ctx, "EntriesTerms", ByteStringType.Immutable, out EntriesTermsContainerSlice);
                    Slice.From(ctx, "EntryIdToLocation", ByteStringType.Immutable, out EntryIdToLocationSlice);
                    Slice.From(ctx, "LastEntryId", ByteStringType.Immutable, out LastEntryIdSlice);
                    Slice.From(ctx, "EntriesToTerms", ByteStringType.Immutable, out EntriesToTermsSlice);
                    Slice.From(ctx, "EntriesToTermsMax", ByteStringType.Immutable, out EntriesToTermsMaxSlice);
                    Slice.From(ctx, "EntriesToSpatial", ByteStringType.Immutable, out EntriesToSpatialSlice);
                    Slice.From(ctx, "DynamicFieldsAnalyzers", ByteStringType.Immutable, out DynamicFieldsAnalyzersSlice);
                    Slice.From(ctx, "NumberOfTermsInIndex", ByteStringType.Immutable, out NumberOfTermsInIndex);
                    Slice.From(ctx, "MultipleTermsInField", ByteStringType.Immutable, out MultipleTermsInField);
                    Slice.From(ctx, "NullPostingLists", ByteStringType.Immutable, out NullPostingLists);
                    Slice.From(ctx, "NonExistingPostingLists", ByteStringType.Immutable, out NonExistingPostingLists);
                    Slice.From(ctx, "VectorFieldsRootPages", ByteStringType.Immutable, out VectorFieldsRootPagesSlice);
                    Slice.From(ctx, "PaginationBasedOnEntryIdSupportStatus", ByteStringType.Immutable, out PaginationBasedOnEntryIdSupportStatus);
                }
            }
        }

        public static class StorageMask
        {
            public const long ContainerType = ~0b11;
        }
        
        public static class Search
        {
            public const byte Asterisk = (byte)'*';

            public const byte QuestionMark = (byte)'?';

            public static readonly SearchValues<byte> PatternSymbols = SearchValues.Create([Asterisk, QuestionMark]);

            [Flags]
            public enum SearchMatchOptions
            {
                TermMatch = 0,
                StartsWith = 1,
                EndsWith = 1 << 1,
                Exists = 1 << 2,
                Contains = StartsWith | EndsWith,
                PatternMatch = 1 << 3
            }

            public enum Operator
            {
                Or,
                And
            }
        }

        public static class Analyzers
        {
            public const int DefaultBufferForAnalyzers = 4 * Sparrow.Global.Constants.Size.Kilobyte;
        }

        public static class Suggestions
        {
            public const int DefaultNGramSize = 4;

            public const float DefaultAccuracy = 0.7f;
        }
        
        /// <summary>
        /// Constants used for QueryExecution.
        /// </summary>
        internal static class QueryInspectionNode
        {
            internal const string FieldName = nameof(FieldName);
            internal const string IsBoosting = nameof(IsBoosting);
            
            /// <summary>
            /// Term used in primitive. For primitives that uses multiple term we will output string as 'term1, term2,...'.
            /// </summary>
            internal const string Term = nameof(Term);
            
            /// <summary>
            /// EndsWith term
            /// </summary>
            internal const string Suffix = nameof(Suffix);
            
            /// <summary>
            /// StartsWith term
            /// </summary>
            internal const string Prefix = nameof(Prefix);
            
            /// <summary>
            /// Values of range queries.
            /// </summary>
            internal const string LowValue = nameof(LowValue);
            internal const string HighValue = nameof(HighValue);

            /// <summary>
            /// Indicates if Low/High value is inclusive or exclusive.
            /// </summary>
            internal const string LowOption = nameof(LowOption);
            internal const string HighOption = nameof(HighOption);
            
            /// <summary>
            /// Indicates direction of crawling on the tree. 
            /// </summary>
            internal const string IteratorDirection = nameof(IteratorDirection);
            
            /// <summary>
            /// Count of documents from primitive.
            /// </summary>
            internal const string Count = nameof(Count);

            /// <summary>
            /// Final number of results a post-filter match (spatial/vector) actually produced,
            /// surfaced so the query-plan graph's Result node can show output=N.
            /// </summary>
            internal const string MatchedResults = nameof(MatchedResults);
            
            /// <summary>
            /// Boost factor for boost(InnerQuery, BoostFactor)
            /// </summary>
            internal const string BoostFactor = nameof(BoostFactor);
            
            /// <summary>
            /// Used for entry scan predicates. Multiple comparers are serialized as a string for inspection output.
            /// </summary>
            internal const string Comparer = nameof(Comparer);
            
            /// <summary>
            /// Used for UnaryMatch to determinate which operation is executed.
            /// </summary>
            internal const string Operation = nameof(Operation);
            
            //Sorting:
            /// <summary>
            /// Indicates central point for distance sorting
            /// </summary>
            internal const string Point = nameof(Point);
            
            /// <summary>
            /// Round property for spatial order by distance()
            /// </summary>
            internal const string Round = nameof(Round);
            /// <summary>
            /// Kilometers or miles.
            /// </summary>
            internal const string Units = nameof(Units);
            
            /// <summary>
            /// Seed for order by random()
            /// </summary>
            internal const string RandomSeed = nameof(RandomSeed);

            /// <summary>
            /// Indicates if order is ascending.
            /// </summary>
            internal const string Ascending = nameof(Ascending);
            
            /// <summary>
            /// Indicates type of sorted field. (eg, long, alphanumerical etc)
            /// </summary>
            internal const string FieldType = nameof(FieldType);

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public static string IterationDirectionName<TLookupIterator>(in TLookupIterator lookupIterator)
                where TLookupIterator : struct, ILookupIterator
            {
                return lookupIterator.IsForward ? "Forward" : "Backward";
            }
            
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public static string IterationDirectionName<TLookupIterator>()
                where TLookupIterator : struct, ILookupIterator
            {
                return default(TLookupIterator).IsForward ? "Forward" : "Backward";
            }
        }
    }
}

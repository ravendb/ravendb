using System;
using System.Runtime.InteropServices;

namespace Corax.Indexing
{
    /// <summary>
    /// Strongly-typed document entry identifier. Prevents confusion with ContainerEntryId (storage layer)
    /// since both were represented as raw longs. The type system now catches ID misuse at compile time,
    /// eliminating bugs like deduplication failures, duplicate processing, corruption, and wrong query results.
    /// </summary>
    [StructLayout(LayoutKind.Explicit, Size = sizeof(long))]
    public readonly struct DocumentEntryId : IEquatable<DocumentEntryId>, IComparable<DocumentEntryId>
    {
        [FieldOffset(0)]
        private readonly long _id;

        public DocumentEntryId(long id)
        {
            _id = id;
        }

        public static readonly DocumentEntryId Invalid = new(-1);

        public bool IsValid => _id > 0;
        public bool IsEmpty => _id == 0;

        public static explicit operator long(DocumentEntryId entryId) => entryId._id;
        public static explicit operator DocumentEntryId(long id) => new(id);

        public bool Equals(DocumentEntryId other) => _id == other._id;
        public override bool Equals(object obj) => obj is DocumentEntryId other && Equals(other);
        public override int GetHashCode() => _id.GetHashCode();
        public override string ToString() => $"{nameof(DocumentEntryId)}({_id})";

        public int CompareTo(DocumentEntryId other) => _id.CompareTo(other._id);

        public static bool operator ==(DocumentEntryId left, DocumentEntryId right) => left._id == right._id;
        public static bool operator !=(DocumentEntryId left, DocumentEntryId right) => left._id != right._id;
        public static bool operator <(DocumentEntryId left, DocumentEntryId right) => left._id < right._id;
        public static bool operator >(DocumentEntryId left, DocumentEntryId right) => left._id > right._id;
        public static bool operator <=(DocumentEntryId left, DocumentEntryId right) => left._id <= right._id;
        public static bool operator >=(DocumentEntryId left, DocumentEntryId right) => left._id >= right._id;
    }
}

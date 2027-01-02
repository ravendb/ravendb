using System;

namespace Voron.Data.RawData
{
    /// <summary>
    /// Values that got new ids. A listener removes all the old ids before it adds the new ones: a new id can be the old id of
    /// another value in the list.
    /// </summary>
    public delegate void DataMovedDelegate(ReadOnlySpan<MovedValue> moved);

    /// <summary>A value that got a new id. <see cref="Data"/> is not compressed, and is valid only during the notification.</summary>
    public readonly struct MovedValue(long previousId, long newId, byte* data, int size, bool compressed)
    {
        public readonly long PreviousId = previousId;
        public readonly long NewId = newId;
        public readonly byte* Data = data;
        public readonly int Size = size;
        public readonly bool Compressed = compressed;
    }
}

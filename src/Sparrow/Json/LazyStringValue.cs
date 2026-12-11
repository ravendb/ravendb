using System;
#if NET6_0_OR_GREATER
using System.Diagnostics.CodeAnalysis;
#endif
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text;
using Sparrow.Binary;
using Sparrow.Utils;

namespace Sparrow.Json
{
    internal sealed class LazyStringValueComparer : IEqualityComparer<LazyStringValue>
    {
        public static readonly LazyStringValueComparer Instance = new LazyStringValueComparer();

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Equals(LazyStringValue x, LazyStringValue y)
        {
            if (x == y)
                return true;
            if (x == null || y == null)
                return false;
            return x.Equals(y);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetHashCode(LazyStringValue obj)
        {
            return obj.GetHashCode();
        }
    }

    internal struct LazyStringValueStructComparer : IEqualityComparer<LazyStringValue>
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Equals(LazyStringValue x, LazyStringValue y)
        {
            if (x == y)
                return true;
            if (x == null || y == null)
                return false;
            return x.CompareTo(y) == 0;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int GetHashCode(LazyStringValue obj)
        {
            unsafe
            {
                //PERF: JIT will remove the corresponding line based on the target architecture using dead code removal.
                if (IntPtr.Size == 4)
                    return (int)Hashing.XXHash32.CalculateInline(obj.Buffer, obj.Size);
                return (int)Hashing.XXHash64.CalculateInline(obj.Buffer, (ulong)obj.Size);
            }
        }
    }

    // PERF: Sealed because in CoreCLR 2.0 it will devirtualize virtual calls methods like GetHashCode.
    public sealed unsafe class LazyStringValue : IComparable<string>, IEquatable<string>,
        IComparable<LazyStringValue>, IEquatable<LazyStringValue>, IDisposable, IComparable, IConvertible, IEnumerable<char>
#if NET8_0_OR_GREATER
    , ISpanFormattable
#endif
    {
        internal JsonOperationContext _context;
        private string _string;

        private string MaterializeStringValue => ToString();

        private byte* _buffer;
        public byte this[int index] => Buffer[index];
        public byte* Buffer => _buffer;

        private int _size;
        public int Size => _size;

        private int _length;

        public int Length
        {
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            get
            {
                // Lazily load the length from the buffer. This is an O(n)
                if (_length == -1 && Buffer != null)
                    _length = Encodings.Utf8.GetCharCount(Buffer, Size);
                return _length;
            }
        }

        public bool EqualsOrdinalIgnoreCase(LazyStringValue other)
        {
            return CompareToOrdinalIgnoreCase(this.Buffer, Size, other.Buffer, other.Size) == 0;
        }


        public static int CompareToOrdinalIgnoreCase(byte* strA, int strALen, byte* strB, int strBLen)
        {
            int length = Math.Min(strALen, strBLen);
            {
                byte* a = strA;
                byte* b = strB;

                while (length != 0 && (*a <= 0x7F) && (*b <= 0x7F))
                {
                    int charA = *a;
                    int charB = *b;

                    if (charA == charB)
                    {
                        a++; b++;
                        length--;
                        continue;
                    }

                    // uppercase both chars - notice that we need just one compare per char
                    if ((uint)(charA - 'a') <= 'z' - 'a') charA -= 0x20;
                    if ((uint)(charB - 'a') <= 'z' - 'a') charB -= 0x20;

                    // Return the (case-insensitive) difference between them.
                    if (charA != charB)
                        return charA - charB;

                    // Next char
                    a++; b++;
                    length--;
                }

                if (length == 0)
                    return strALen - strBLen;

                return string.Compare(
                    Encoding.UTF8.GetString(strA, strALen),
                    Encoding.UTF8.GetString(strB, strBLen),
                    StringComparison.OrdinalIgnoreCase);
            }
        }

        public Span<byte> AsSpan()
        {
            return new Span<byte>(_buffer, _size);
        }

        public ReadOnlySpan<byte> AsReadOnlySpan()
        {
            return new ReadOnlySpan<byte>(_buffer, _size);
        }


        public void CopyTo(byte* dest)
        {
            Memory.Copy(dest, _buffer, _size);
        }

        public LazyStringValue Clone(JsonOperationContext context)
        {
            if (_size == 0)
                return context.Empty;

            return context.GetLazyString(_buffer, _size, longLived: false);
        }

        public LazyStringValue CloneOnSameContext()
        {
            if (_size == 0)
                return _context.Empty;

            return _context.GetLazyString(_buffer, _size, longLived: false);
        }
        
        public LazyStringValue CloneForConcurrentRead(JsonOperationContext context)
        {
            if (_size == 0)
                return context.Empty;

            return context.AllocateStringValue(_string, _buffer, _size);
        }

        public bool HasStringValue => _string != null;

        [ThreadStatic]
        private static char[] _lazyStringTempBuffer;

        [ThreadStatic]
        private static byte[] _lazyStringTempComparisonBuffer;

        private static char[] GetlazyStringTempBuffer(int charCount)
        {
            if (_lazyStringTempBuffer == null || _lazyStringTempBuffer.Length < charCount)
                _lazyStringTempBuffer = new char[Bits.NextAllocationSize(charCount)];
            return _lazyStringTempBuffer;
        }

#if NETCOREAPP3_1_OR_GREATER

        // keeps the per-thread temp buffer below the large object heap threshold (85,000 bytes)
        private const int MaxLengthToDecodeInTempBuffer = 32 * 1024;

        /// <summary>
        /// Decodes the value into the per-thread temp buffer, so string-like searches can run on it without materializing a string.
        /// Longer values are materialized (and cached) as a string instead, so the temp buffer doesn't grow to the largest value seen.
        /// The returned span is valid only until the next use of the temp buffer.
        /// </summary>
        private ReadOnlySpan<char> DecodeToTempBuffer()
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            var length = Length;
            if (length == 0)
                return ReadOnlySpan<char>.Empty;

            if (length > MaxLengthToDecodeInTempBuffer)
                return ToString().AsSpan();

            var buffer = GetlazyStringTempBuffer(length);
            fixed (char* pChars = buffer)
                Encodings.Utf8.GetChars(Buffer, Size, pChars, length);

            return new ReadOnlySpan<char>(buffer, 0, length);
        }

        private int IndexOfInTempBuffer(string value, int startIndex, int count, StringComparison comparisonType)
        {
            if (value == null)
                throw new ArgumentNullException(nameof(value));

            if (comparisonType == StringComparison.Ordinal && startIndex == 0 && count == Length &&
                TryIndexOfOrdinalInBytes(value, out var indexInBytes))
                return indexInBytes;

            var chars = DecodeToTempBuffer();

            if ((uint)startIndex > (uint)chars.Length)
                throw new ArgumentOutOfRangeException(nameof(startIndex), startIndex, "Index was out of range. Must be non-negative and less than or equal to the size of the string.");

            if ((uint)count > (uint)(chars.Length - startIndex))
                throw new ArgumentOutOfRangeException(nameof(count), count, "Count must be positive and count must refer to a location within the string.");

            var index = chars.Slice(startIndex, count).IndexOf(value.AsSpan(), comparisonType);
            return index < 0 ? -1 : index + startIndex;
        }

        /// <summary>
        /// Ordinal search for the value in the UTF-8 bytes of this string, without decoding them: the value is usually much
        /// shorter, so we encode it instead. A UTF-8 encoding is unique, so an ordinal match of the chars is a match of the bytes.
        /// Returns false when the value has unpaired surrogates (they can't be encoded exactly), then the caller has to search the chars.
        /// </summary>
        [SkipLocalsInit]
        private bool TryIndexOfOrdinalInBytes(string value, out int index)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            var bytes = new ReadOnlySpan<byte>(Buffer, Size);

            int byteIndex;
            if (value.Length == 1 && value[0] < 0x80)
            {
                // a single ASCII char is a single byte
                byteIndex = bytes.IndexOf((byte)value[0]);
            }
            else
            {
                // short values (the usual case) are encoded on the stack, a UTF-8 char takes at most 3 bytes per UTF-16 char
                const int maxLengthToEncodeOnStack = 64;
                Span<byte> utf8 = value.Length <= maxLengthToEncodeOnStack
                    ? stackalloc byte[maxLengthToEncodeOnStack * 3]
                    : GetLazyStringTempComparisonBuffer(value.Length);

                if (System.Text.Unicode.Utf8.FromUtf16(value, utf8, out _, out var written, replaceInvalidSequences: false) != System.Buffers.OperationStatus.Done)
                {
                    index = -1;
                    return false;
                }

                byteIndex = bytes.IndexOf(utf8.Slice(0, written));
            }

            // the caller expects a position in chars
            index = byteIndex <= 0 ? byteIndex : Encodings.Utf8.GetCharCount(Buffer, byteIndex);
            return true;
        }

#endif

        private static byte[] GetLazyStringTempComparisonBuffer(int charCount)
        {
            // Inlined from Encodings.Utf8.GetMaxByteCount(charCount) to avoid virtual dispatch indirection.
            var sizeInBytes = (charCount + 1) * 3;
            Debug.Assert(sizeInBytes >= Encodings.Utf8.GetMaxByteCount(charCount));
            if (_lazyStringTempComparisonBuffer == null || _lazyStringTempComparisonBuffer.Length < sizeInBytes)
                _lazyStringTempComparisonBuffer = new byte[Bits.NextAllocationSize(sizeInBytes)];
            return _lazyStringTempComparisonBuffer;
        }

        public int[] EscapePositions;
        public AllocatedMemoryData AllocatedMemoryData;

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public LazyStringValue(string str, byte* buffer, int size, JsonOperationContext context)
        {
            Debug.Assert(context != null);
            _context = context;
            _size = size;
            _buffer = buffer;
            _string = str;
            _length = -1;
        }

        static LazyStringValue()
        {
            ThreadLocalCleanup.ReleaseThreadLocalState += CleanBuffers;
        }

        public static void CleanBuffers()
        {
            _lazyStringTempBuffer = null;
            _lazyStringTempComparisonBuffer = null;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Equals(string other)
        {
#if DEBUG
            if (IsDisposed)
                ThrowAlreadyDisposed();
#endif

            if (_string != null)
                return string.Equals(_string, other, StringComparison.Ordinal);

            if (other is null)
                return false;

            var buffer = GetLazyStringTempComparisonBuffer(other.Length);
            fixed (char* pOther = other)
            fixed (byte* pBuffer = buffer)
            {
                var tmpSize = Encodings.Utf8.GetBytes(pOther, other.Length, pBuffer, buffer.Length);
                if (Size != tmpSize)
                    return false;

                return Memory.CompareInline(Buffer, pBuffer, tmpSize) == 0;
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool Equals(LazyStringValue other)
        {
#if DEBUG
            if (IsDisposed)
                ThrowAlreadyDisposed();
#endif

            int size = Size;
            if (other.Size != size)
                return false;

            return Memory.CompareInline(Buffer, other.Buffer, size) == 0;
        }

        public int CompareTo(string other)
        {
            if (_string != null)
                return string.Compare(_string, other, StringComparison.Ordinal);

            var buffer = GetLazyStringTempComparisonBuffer(other.Length);
            fixed (char* pOther = other)
            fixed (byte* pBuffer = buffer)
            {
                var tmpSize = Encodings.Utf8.GetBytes(pOther, other.Length, pBuffer, buffer.Length);
                return Compare(pBuffer, tmpSize);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int CompareTo(LazyStringValue other)
        {
            if (other.Buffer == Buffer && other.Size == Size)
                return 0;
            return Compare(other.Buffer, other.Size);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public int Compare(byte* other, int otherSize)
        {
#if DEBUG
            if (IsDisposed)
                ThrowAlreadyDisposed();
#endif
            int size = Size;
            var result = Memory.CompareInline(Buffer, other, Math.Min(size, otherSize));
            return result == 0 ? size - otherSize : result;
        }

        public static bool operator !=(LazyStringValue self, LazyStringValue str) => !(self == str);

        public static bool operator !=(LazyStringValue self, string str) => !(self == str);

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static bool operator ==(LazyStringValue self, string str)
        {
            if (ReferenceEquals(self, null) && str == null)
                return true;
            if (ReferenceEquals(self, null) || str == null)
                return false;
            return self.Equals(str);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static bool operator ==(LazyStringValue self, LazyStringValue str)
        {
            if (ReferenceEquals(self, str))
                return true;

            if (ReferenceEquals(self, null))
                return false;
            
            return ReferenceEquals(str, null) == false && self.Equals(str);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static implicit operator string(LazyStringValue self)
        {
            if (self == null)
                return null;
#if DEBUG
            if (self.IsDisposed)
                self.ThrowAlreadyDisposed();
#endif
            return self._string ??
                   (self._string = Encodings.Utf8.GetString(self._buffer, self._size));
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static implicit operator byte[](LazyStringValue self)
        {
            var valueAsString = (string)self;
            return Convert.FromBase64String(valueAsString);
        }

        public static explicit operator short(LazyStringValue self)
        {
            var valueAsString = (string)self;
            if (short.TryParse(valueAsString, NumberStyles.Any, CultureInfo.InvariantCulture, out short result))
                return result;

            throw new InvalidCastException($"Couldn't convert {valueAsString} (LazyStringValue) to int16");
        }

        public static explicit operator int(LazyStringValue self)
        {
            var valueAsString = (string)self;
            if (int.TryParse(valueAsString, NumberStyles.Any, CultureInfo.InvariantCulture, out int result))
                return result;

            throw new InvalidCastException($"Couldn't convert {valueAsString} (LazyStringValue) to int32");
        }

        public static explicit operator long(LazyStringValue self)
        {
            var valueAsString = (string)self;
            if (long.TryParse(valueAsString, NumberStyles.Any, CultureInfo.InvariantCulture, out long result))
                return result;

            throw new InvalidCastException($"Couldn't convert {valueAsString} (LazyStringValue) to int64");
        }

        public static explicit operator decimal(LazyStringValue self)
        {
            var valueAsString = (string)self;
            if (decimal.TryParse(valueAsString, NumberStyles.Any, CultureInfo.InvariantCulture, out decimal result))
                return result;

            throw new InvalidCastException($"Couldn't convert {valueAsString} (LazyStringValue) to decimal");
        }

        public static explicit operator double(LazyStringValue self)
        {
            var valueAsString = (string)self;
            if (double.TryParse(valueAsString, NumberStyles.Any, CultureInfo.InvariantCulture, out double result))
                return result;

            throw new InvalidCastException($"Couldn't convert {valueAsString} (LazyStringValue) to double");
        }

        public static explicit operator float(LazyStringValue self)
        {
            var valueAsString = (string)self;
            if (float.TryParse(valueAsString, NumberStyles.Any, CultureInfo.InvariantCulture, out float result))
                return result;

            throw new InvalidCastException($"Couldn't convert {valueAsString} (LazyStringValue) to float");
        }

        IEnumerator IEnumerable.GetEnumerator()
        {
            return GetEnumerator();
        }

        public IEnumerator<char> GetEnumerator()
        {
            return ToString().GetEnumerator();
        }

        public override bool Equals(object other)
        {
#if DEBUG
            if (IsDisposed)
                ThrowAlreadyDisposed();
#endif
            if (ReferenceEquals(other, this))
                return true;

            switch (other)
            {
                case null:
                    return false;

                case string str:
                    return Equals(str);

                case LazyStringValue lsv:
                    return lsv.Equals(this);

                case LazyCompressedStringValue lcsv:
                    return lcsv.ToLazyStringValue().Equals(this);
            }

            return false;
        }

        private int? _hashCode;

        public override int GetHashCode()
        {
#if DEBUG
            if (IsDisposed)
                ThrowAlreadyDisposed();
#endif
            if (_hashCode.HasValue)
                return _hashCode.Value;

            _hashCode = IntPtr.Size == 4
                ? (int)Hashing.XXHash32.CalculateInline(Buffer, Size)
                : (int)Hashing.XXHash64.CalculateInline(Buffer, (ulong)Size);

            return _hashCode.Value;
        }

        public override string ToString()
        {
            return (string)this; // invoke the implicit string conversion
        }


       
        public bool TryAsCharSpan(Span<char> buffer, out ReadOnlySpan<char> chars, out int required)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
            {
                chars = _string.AsSpan();
                required = _string.Length;
                return true;
            }

            required = Encodings.Utf8.GetMaxCharCount(Size);
            if (required > buffer.Length)
            {
                chars = default;
                return false;
            }

#if NETCOREAPP
            var written = Encodings.Utf8.GetChars(new ReadOnlySpan<byte>(_buffer, Size), buffer);
#else
            int written;
            fixed (char* pBuffer = buffer)
                written = Encodings.Utf8.GetChars(_buffer, Size, pBuffer, buffer.Length);
#endif
            chars = buffer.Slice(0, written);
            return true;
        }

#if NET8_0_OR_GREATER
        public string ToString(string format, IFormatProvider formatProvider) => ToString();

        public bool TryFormat(Span<char> destination, out int charsWritten, ReadOnlySpan<char> format, IFormatProvider provider)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (destination.Length < Length)
            {
                charsWritten = 0;
                return false;
            }
            
            if (_string != null)
            {
                if (_string.AsSpan().TryCopyTo(destination))
                {
                    charsWritten = _string.Length;
                    return true;
                }
            }
            else 
            {
                fixed (char* pDestination = destination)
                {
                    if(Encodings.Utf8.GetChars(Buffer, Size, pDestination, destination.Length) == Length)
                    {
                        charsWritten = Length;
                        return true;
                    }
                }
            }
            charsWritten = 0;
            return false;
        }

        public bool TryCopyTo(Span<char> destination)
        {
            return TryFormat(destination, out _, default, null);
        }
#endif
        
        public int CompareTo(object obj)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (obj == null)
                return 1;

            var lsv = obj as LazyStringValue;

            if (lsv != null)
                return CompareTo(lsv);

            var s = obj as string;

            if (s != null)
                return CompareTo(s);

            throw new NotSupportedException($"Cannot compare LazyStringValue to object of type {obj.GetType().Name}");
        }

        public bool IsDisposed;

        private void ThrowAlreadyDisposed()
        {
            throw new ObjectDisposedException(nameof(LazyStringValue));
        }

        public void Dispose()
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            ReturnAllocatedMemory();

            IsDisposed = true;
        }

        private void ReturnAllocatedMemory()
        {
            if (AllocatedMemoryData == null)
                return;

            if (_context.Generation == AllocatedMemoryData.ContextGeneration)
            {
                _context.ReturnMemory(AllocatedMemoryData);
            }

            AllocatedMemoryData = null;
        }

        public bool Contains(char value)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
                return _string.Contains(value);

#if NETCOREAPP3_1_OR_GREATER
            return DecodeToTempBuffer().IndexOf(value) >= 0;
#else
            return ToString().Contains(value);
#endif
        }

#if NETCOREAPP3_1_OR_GREATER

        public bool Contains(char value, StringComparison comparisonType)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
                return _string.Contains(value, comparisonType);

            return DecodeToTempBuffer().IndexOf(new ReadOnlySpan<char>(in value), comparisonType) >= 0;
        }

#endif

        public bool Contains(string value)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
                return _string.Contains(value);

#if NETCOREAPP3_1_OR_GREATER
            if (value == null)
                throw new ArgumentNullException(nameof(value));

            // every char takes at least one byte
            if (value.Length > Size)
                return false;

            if (TryIndexOfOrdinalInBytes(value, out var index))
                return index >= 0;

            return DecodeToTempBuffer().IndexOf(value.AsSpan()) >= 0;
#else
            return ToString().Contains(value);
#endif
        }

#if NETCOREAPP3_1_OR_GREATER

        public bool Contains(string value, StringComparison comparisonType)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
                return _string.Contains(value, comparisonType);

            if (value == null)
                throw new ArgumentNullException(nameof(value));

            if (comparisonType == StringComparison.Ordinal)
            {
                // every char takes at least one byte
                if (value.Length > Size)
                    return false;

                if (TryIndexOfOrdinalInBytes(value, out var index))
                    return index >= 0;
            }

            return DecodeToTempBuffer().IndexOf(value.AsSpan(), comparisonType) >= 0;
        }

#endif

#if NET11_0_OR_GREATER

        public bool Contains(Rune value)
        {
            return ToString().Contains(value);
        }

        public bool Contains(Rune value, StringComparison comparisonType)
        {
            return ToString().Contains(value, comparisonType);
        }

#endif

        public bool EndsWith(string value)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
                return _string.EndsWith(value, StringComparison.Ordinal);

            if (value == null)
                throw new ArgumentNullException(nameof(value));
            // Every UTF8 character uses at least 1 byte
            if (value.Length > Size)
                return false;
            if (value.Length == 0)
                return true;

            // We are assuming these values are going to be relatively constant throughout the object lifespan
            LazyStringValue converted = _context.GetLazyStringForFieldWithCaching(value);
            return EndsWith(converted);
        }

        public bool EndsWith(LazyStringValue value)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();
            if (value.Size > Size)
                return false;

            return Memory.Compare(Buffer + (Size - value.Size), value.Buffer, value.Size) == 0;
        }

        public bool EndsWith(string value, StringComparison comparisonType)
        {
#if NETCOREAPP3_1_OR_GREATER
            if (_string != null)
                return _string.EndsWith(value, comparisonType);

            if (value == null)
                throw new ArgumentNullException(nameof(value));

            return DecodeToTempBuffer().EndsWith(value.AsSpan(), comparisonType);
#else
            return ToString().EndsWith(value, comparisonType);
#endif
        }

#if !NETSTANDARD1_3

        public bool EndsWith(string value, bool ignoreCase, CultureInfo culture)
        {
            return ToString().EndsWith(value, ignoreCase, culture);
        }

#endif

        public bool EndsWith(char value)
        {
            return EndsWith(value.ToString());
        }

#if NET11_0_OR_GREATER

        public bool EndsWith(char value, StringComparison comparisonType)
        {
            return ToString().EndsWith(value, comparisonType);
        }

        public bool EndsWith(Rune value)
        {
            return ToString().EndsWith(value);
        }

        public bool EndsWith(Rune value, StringComparison comparisonType)
        {
            return ToString().EndsWith(value, comparisonType);
        }

#endif

        public int IndexOf(char value)
        {
            return IndexOf(value, 0, Length);
        }

#if NETCOREAPP3_1_OR_GREATER

        public int IndexOf(char value, StringComparison comparisonType)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
                return _string.IndexOf(value, comparisonType);

            return DecodeToTempBuffer().IndexOf(new ReadOnlySpan<char>(in value), comparisonType);
        }

#endif

        public int IndexOf(char value, int startIndex)
        {
            return IndexOf(value, startIndex, Length - startIndex);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void ValidateIndexes(int startIndex, int count)
        {
            if (startIndex < 0 || count < 0)
                throw new ArgumentOutOfRangeException($"count ({count}) or startIndex ({startIndex}) is negative.");

            if (startIndex > Length)
                throw new ArgumentOutOfRangeException(nameof(startIndex), startIndex, $"startIndex ({startIndex}) is greater than the length of this string.");

            if (count > Length - startIndex)
                throw new ArgumentOutOfRangeException(nameof(count), count, $"count ({count}) is greater than the length of this string minus startIndex.");
        }

        public int IndexOf(char value, int startIndex, int count)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
                return _string.IndexOf(value, startIndex, count);

            ValidateIndexes(startIndex, count);

            var buffer = GetlazyStringTempBuffer(Length);
            fixed (char* pChars = buffer)
                Encodings.Utf8.GetChars(Buffer, Size, pChars, Length);

            for (int i = startIndex; i < startIndex + count; i++)
            {
                if (buffer[i] == value)
                    return i;
            }

            return -1;
        }

        public int IndexOf(string value)
        {
#if NETCOREAPP3_1_OR_GREATER
            if (_string != null)
                return _string.IndexOf(value, StringComparison.Ordinal);

            return IndexOfInTempBuffer(value, 0, Length, StringComparison.Ordinal);
#else
            return ToString().IndexOf(value, StringComparison.Ordinal);
#endif
        }

        public int IndexOf(string value, int startIndex)
        {
#if NETCOREAPP3_1_OR_GREATER
            if (_string != null)
                return _string.IndexOf(value, startIndex);

            // like string.IndexOf(string, int), this is a culture-sensitive search
            return IndexOfInTempBuffer(value, startIndex, Length - startIndex, StringComparison.CurrentCulture);
#else
            return ToString().IndexOf(value, startIndex);
#endif
        }

        public int IndexOf(string value, int startIndex, int count)
        {
#if NETCOREAPP3_1_OR_GREATER
            if (_string != null)
                return _string.IndexOf(value, startIndex, count);

            // like string.IndexOf(string, int, int), this is a culture-sensitive search
            return IndexOfInTempBuffer(value, startIndex, count, StringComparison.CurrentCulture);
#else
            return ToString().IndexOf(value, startIndex, count);
#endif
        }

        public int IndexOf(string value, int startIndex, StringComparison comparisonType)
        {
#if NETCOREAPP3_1_OR_GREATER
            if (_string != null)
                return _string.IndexOf(value, startIndex, comparisonType);

            return IndexOfInTempBuffer(value, startIndex, Length - startIndex, comparisonType);
#else
            return ToString().IndexOf(value, startIndex, comparisonType);
#endif
        }

        public int IndexOf(string value, int startIndex, int count, StringComparison comparisonType)
        {
#if NETCOREAPP3_1_OR_GREATER
            if (_string != null)
                return _string.IndexOf(value, startIndex, count, comparisonType);

            return IndexOfInTempBuffer(value, startIndex, count, comparisonType);
#else
            return ToString().IndexOf(value, startIndex, count, comparisonType);
#endif
        }

        public int IndexOf(string value, StringComparison comparisonType)
        {
#if NETCOREAPP3_1_OR_GREATER
            if (_string != null)
                return _string.IndexOf(value, comparisonType);

            return IndexOfInTempBuffer(value, 0, Length, comparisonType);
#else
            return ToString().IndexOf(value, comparisonType);
#endif
        }

#if NET11_0_OR_GREATER

        public int IndexOf(char value, int startIndex, int count, StringComparison comparisonType)
        {
            return ToString().IndexOf(value, startIndex, count, comparisonType);
        }

        public int IndexOf(Rune value)
        {
            return ToString().IndexOf(value);
        }

        public int IndexOf(Rune value, int startIndex)
        {
            return ToString().IndexOf(value, startIndex);
        }

        public int IndexOf(Rune value, int startIndex, int count)
        {
            return ToString().IndexOf(value, startIndex, count);
        }

        public int IndexOf(Rune value, StringComparison comparisonType)
        {
            return ToString().IndexOf(value, comparisonType);
        }

        public int IndexOf(Rune value, int startIndex, StringComparison comparisonType)
        {
            return ToString().IndexOf(value, startIndex, comparisonType);
        }

        public int IndexOf(Rune value, int startIndex, int count, StringComparison comparisonType)
        {
            return ToString().IndexOf(value, startIndex, count, comparisonType);
        }

#endif

        public int IndexOfAny(char[] anyOf)
        {
            return IndexOfAny(anyOf, 0, Length);
        }

        public int IndexOfAny(char[] anyOf, int startIndex)
        {
            return IndexOfAny(anyOf, startIndex, Length - startIndex);
        }

        public int IndexOfAny(char[] anyOf, int startIndex, int count)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
                return _string.IndexOfAny(anyOf, startIndex, count);

            ValidateIndexes(startIndex, count);

            var buffer = GetlazyStringTempBuffer(Length);
            fixed (char* pChars = buffer)
                Encodings.Utf8.GetChars(Buffer, Size, pChars, Length);

            for (int i = startIndex; i < startIndex + count; i++)
            {
                if (anyOf.Contains(buffer[i]))
                    return i;
            }

            return -1;
        }

        public string Insert(int startIndex, string value)
        {
            return ToString().Insert(startIndex, value);
        }

        public int LastIndexOf(char value)
        {
            return LastIndexOf(value, Length - 1, Length);
        }

        public int LastIndexOf(char value, int startIndex)
        {
            return LastIndexOf(value, startIndex, startIndex);
        }

        public int LastIndexOf(char value, int startIndex, int count)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
                return _string.LastIndexOf(value, startIndex, count);

            ValidateIndexes(Length - startIndex - 1, count);

            var buffer = GetlazyStringTempBuffer(Length);

            fixed (char* pChars = buffer)
                Encodings.Utf8.GetChars(Buffer, Size, pChars, Length);

            for (int i = startIndex; i > startIndex - count; i--)
            {
                if (buffer[i] == value)
                    return i;
            }

            return -1;
        }

        public int LastIndexOf(string value)
        {
            if (_string != null)
                return _string.LastIndexOf(value, StringComparison.Ordinal);

#if NETCOREAPP3_1_OR_GREATER
            return LastIndexOf(value, StringComparison.Ordinal);
#else
            return ToString().LastIndexOf(value, StringComparison.Ordinal);
#endif
        }

        public int LastIndexOf(string value, StringComparison comparisonType)
        {
#if NETCOREAPP3_1_OR_GREATER
            if (_string != null)
                return _string.LastIndexOf(value, comparisonType);

            if (value == null)
                throw new ArgumentNullException(nameof(value));

            return DecodeToTempBuffer().LastIndexOf(value.AsSpan(), comparisonType);
#else
            return ToString().LastIndexOf(value, comparisonType);
#endif
        }

        public int LastIndexOf(string value, int startIndex)
        {
            return ToString().LastIndexOf(value, startIndex);
        }

        public int LastIndexOf(string value, int startIndex, int count)
        {
            return ToString().LastIndexOf(value, startIndex, count);
        }

        public int LastIndexOf(string value, int startIndex, StringComparison comparisonType)
        {
            return ToString().LastIndexOf(value, startIndex, comparisonType);
        }

        public int LastIndexOf(string value, int startIndex, int count, StringComparison comparisonType)
        {
            return ToString().LastIndexOf(value, startIndex, count, comparisonType);
        }

#if NET11_0_OR_GREATER

        public int LastIndexOf(char value, int startIndex, int count, StringComparison comparisonType)
        {
            return ToString().LastIndexOf(value, startIndex, count, comparisonType);
        }

        public int LastIndexOf(Rune value)
        {
            return ToString().LastIndexOf(value);
        }

        public int LastIndexOf(Rune value, int startIndex)
        {
            return ToString().LastIndexOf(value, startIndex);
        }

        public int LastIndexOf(Rune value, int startIndex, int count)
        {
            return ToString().LastIndexOf(value, startIndex, count);
        }

        public int LastIndexOf(Rune value, StringComparison comparisonType)
        {
            return ToString().LastIndexOf(value, comparisonType);
        }

        public int LastIndexOf(Rune value, int startIndex, StringComparison comparisonType)
        {
            return ToString().LastIndexOf(value, startIndex, comparisonType);
        }

        public int LastIndexOf(Rune value, int startIndex, int count, StringComparison comparisonType)
        {
            return ToString().LastIndexOf(value, startIndex, count, comparisonType);
        }

#endif

        public int LastIndexOfAny(char[] anyOf)
        {
            return LastIndexOfAny(anyOf, Length - 1, Length);
        }

        public int LastIndexOfAny(char[] anyOf, int startIndex)
        {
            return LastIndexOfAny(anyOf, startIndex, startIndex);
        }

        public int LastIndexOfAny(char[] anyOf, int startIndex, int count)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
                return _string.LastIndexOfAny(anyOf, startIndex, count);

            ValidateIndexes(Length - startIndex - 1, count);

            var buffer = GetlazyStringTempBuffer(Length);

            fixed (char* pChars = buffer)
                Encodings.Utf8.GetChars(Buffer, Size, pChars, Length);

            for (int i = startIndex; i > startIndex - count; i--)
            {
                if (anyOf.Contains(buffer[i]))
                    return i;
            }

            return -1;
        }

        public string PadLeft(int totalWidth)
        {
            return ToString().PadLeft(totalWidth);
        }

        public string PadLeft(int totalWidth, char paddingChar)
        {
            return ToString().PadLeft(totalWidth, paddingChar);
        }

        public string PadRight(int totalWidth)
        {
            return ToString().PadRight(totalWidth);
        }

        public string PadRight(int totalWidth, char paddingChar)
        {
            return ToString().PadRight(totalWidth, paddingChar);
        }

        public string Remove(int startIndex)
        {
            return ToString().Remove(startIndex);
        }

        public string Remove(int startIndex, int count)
        {
            return ToString().Remove(startIndex, count);
        }

        public string Replace(char oldChar, char newChar)
        {
            return ToString().Replace(oldChar, newChar);
        }

        public string Replace(string oldValue, string newValue)
        {
            return ToString().Replace(oldValue, newValue);
        }

        public string Replace(string oldValue, string newValue, bool ignoreCase, CultureInfo culture)
        {
            throw new NotSupportedException();
        }

        public string Replace(string oldValue, string newValue, StringComparison comparisonType)
        {
            throw new NotSupportedException();
        }

#if NET11_0_OR_GREATER

        public string Replace(Rune oldRune, Rune newRune)
        {
            return ToString().Replace(oldRune, newRune);
        }

#endif

        public string Substring(int startIndex)
        {
            return ToString().Substring(startIndex);
        }

        public string Substring(int startIndex, int length)
        {
            return ToString().Substring(startIndex, length);
        }

        public string Normalize()
        {
            return ToString().Normalize();
        }

        public string Normalize(NormalizationForm normalizationForm)
        {
            return ToString().Normalize(normalizationForm);
        }

        public bool IsNormalized()
        {
            return ToString().IsNormalized();
        }

        public bool IsNormalized(NormalizationForm normalizationForm)
        {
            return ToString().IsNormalized(normalizationForm);
        }

        public string[] Split(char separator, StringSplitOptions options = StringSplitOptions.None)
        {
            return Split(new[] { separator }, options);
        }

        public string[] Split(char separator, int count, StringSplitOptions options = StringSplitOptions.None)
        {
            return ToString().Split(new[] { separator }, count, options);
        }

        public string[] Split(string separator, StringSplitOptions options = StringSplitOptions.None)
        {
            return Split(new[] { separator }, options);
        }

        public string[] Split(string separator, int count, StringSplitOptions options = StringSplitOptions.None)
        {
            return ToString().Split(new[] { separator }, count, options);
        }

        public string[] Split(char[] separator)
        {
            return ToString().Split(separator, StringSplitOptions.None);
        }

        public string[] Split(char[] separator, int count)
        {
            return ToString().Split(separator, count, StringSplitOptions.None);
        }

        public string[] Split(char[] separator, StringSplitOptions options)
        {
            return ToString().Split(separator, options);
        }

        public string[] Split(char[] separator, int count, StringSplitOptions options)
        {
            return ToString().Split(separator, count, options);
        }

        public string[] Split(string[] separator, StringSplitOptions options = StringSplitOptions.None)
        {
            return ToString().Split(separator, options);
        }

        public string[] Split(string[] separator, int count, StringSplitOptions options = StringSplitOptions.None)
        {
            return ToString().Split(separator, count, options);
        }

#if NET9_0_OR_GREATER
        public string[] Split(scoped ReadOnlySpan<char> separator)
        {
            return ToString().Split(separator);
        }
#endif

#if NET11_0_OR_GREATER
        public string[] Split(Rune separator, StringSplitOptions options = StringSplitOptions.None)
        {
            return ToString().Split(separator, options);
        }

        public string[] Split(Rune separator, int count, StringSplitOptions options = StringSplitOptions.None)
        {
            return ToString().Split(separator, count, options);
        }
#endif

        public bool StartsWith(string value)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (_string != null)
                return _string.StartsWith(value, StringComparison.Ordinal);

            if (value == null)
                throw new ArgumentNullException(nameof(value));
            // Every UTF8 character uses at least 1 byte
            if (value.Length > Size)
                return false;
            if (value.Length == 0)
                return true;

            // We are assuming these values are going to be relatively constant throughout the object lifespan
            LazyStringValue converted = _context.GetLazyStringForFieldWithCaching(value);
            return StartsWith(converted);
        }

        public bool StartsWith(LazyStringValue value)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (value.Size > Size)
                return false;

            return Memory.Compare(Buffer, value.Buffer, value.Size) == 0;
        }

        public bool StartsWith(ReadOnlySpan<byte> value)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (value.Length > Size)
                return false;


            return AsSpan().StartsWith(value);
        }


        public bool StartsWith(string value, StringComparison comparisionType)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (value.Length > Size)
                return false;

#if NETCOREAPP3_1_OR_GREATER
            if (_string != null)
                return _string.StartsWith(value, comparisionType);

            return DecodeToTempBuffer().StartsWith(value.AsSpan(), comparisionType);
#else
            return ToString().StartsWith(value, comparisionType);
#endif
        }

#if !NETSTANDARD1_3

        public bool StartsWith(string value, bool ignoreCase, CultureInfo culture)
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            if (value.Length > Size)
                return false;

            return ToString().StartsWith(value, ignoreCase, culture);
        }

#endif

        public bool StartsWith(char value)
        {
            return StartsWith(value.ToString());
        }

#if NET11_0_OR_GREATER

        public bool StartsWith(char value, StringComparison comparisonType)
        {
            return ToString().StartsWith(value, comparisonType);
        }

        public bool StartsWith(Rune value)
        {
            return ToString().StartsWith(value);
        }

        public bool StartsWith(Rune value, StringComparison comparisonType)
        {
            return ToString().StartsWith(value, comparisonType);
        }

#endif

        public char[] ToArray()
        {
            return ToString().ToArray();
        }

        public char[] ToCharArray()
        {
            return ToString().ToCharArray();
        }

        public char[] ToCharArray(int startIndex, int length)
        {
            return ToString().ToCharArray(startIndex, length);
        }

        public string ToLower()
        {
            return ToString().ToLower();
        }

#if !NETSTANDARD1_3

        public string ToLower(CultureInfo culture)
        {
            return ToString().ToLower(culture);
        }

#endif

        public string ToLowerInvariant()
        {
            return ToString().ToLowerInvariant();
        }

#if NET11_0_OR_GREATER

        public string ToLowerOrdinal()
        {
            return ToString().ToLowerOrdinal();
        }

#endif

        public string ToUpper()
        {
            return ToString().ToUpper();
        }

#if !NETSTANDARD1_3

        public string ToUpper(CultureInfo culture)
        {
            return ToString().ToUpper(culture);
        }

#endif

        public string ToUpperInvariant()
        {
            return ToString().ToUpperInvariant();
        }

#if NET11_0_OR_GREATER

        public string ToUpperOrdinal()
        {
            return ToString().ToUpperOrdinal();
        }

#endif

        public string Trim()
        {
            return ToString().Trim();
        }

        public string Trim(char trimChar)
        {
            return ToString().Trim(trimChar);
        }

        public string Trim(params char[] trimChars)
        {
            return ToString().Trim(trimChars);
        }

        public string TrimEnd()
        {
            return ToString().TrimEnd();
        }

        public string TrimEnd(char trimChar)
        {
            return ToString().TrimEnd(trimChar);
        }

        public string TrimEnd(params char[] trimChars)
        {
            return ToString().TrimEnd(trimChars);
        }

        public string TrimStart()
        {
            return ToString().TrimStart();
        }

        public string TrimStart(char trimChar)
        {
            return ToString().TrimStart(trimChar);
        }

        public string TrimStart(params char[] trimChars)
        {
            return ToString().TrimStart(trimChars);
        }

        public string Reverse()
        {
            if (IsDisposed)
                ThrowAlreadyDisposed();

            var maxCharCount = Encodings.Utf8.GetMaxCharCount(Length);
            var charBuf = GetlazyStringTempBuffer(maxCharCount);

            var buffer = _buffer;

            // in case we received a string, with no _buffer
            if (buffer == null)
            {
                fixed (char* stringBuffer = _string)
                {
                    buffer = (byte*)stringBuffer;
                    return GetReversedStringFromBuffer(buffer, charBuf);
                }
            }

            return GetReversedStringFromBuffer(buffer, charBuf);
        }

        private string GetReversedStringFromBuffer(byte* buffer, char[] charBuf)
        {
            fixed (char* pChars = charBuf)
            {
                var chars = Encodings.Utf8.GetChars(buffer, Length, pChars, charBuf.Length);
                Array.Reverse(charBuf, 0, chars);
                return new string(charBuf, 0, chars);
            }
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Reset()
        {
            Renew(null, null, 0, null);
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Renew(string str, byte* buffer, int size, JsonOperationContext context)
        {
            Debug.Assert(size >= 0);

            ReturnAllocatedMemory();

            _size = size;
            _buffer = buffer;
            _string = str;
            _length = -1;
            EscapePositions = null;
            IsDisposed = false;
            AllocatedMemoryData = null;
            _hashCode = default;
            _context = context;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public bool IsControlCodeCharacter(out byte b)
        {
            Debug.Assert(Size == 1);

            b = Buffer[0];
            // control code characters
            return b < 32 || (b >= 127 && b <= 159);
        }

        public TypeCode GetTypeCode()
        {
            return MaterializeStringValue.GetTypeCode();
        }

        public bool ToBoolean(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToBoolean(provider);
        }

        public byte ToByte(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToByte(provider);
        }

        public char ToChar(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToChar(provider);
        }

        public DateTime ToDateTime(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToDateTime(provider);
        }

        public decimal ToDecimal(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToDecimal(provider);
        }

        public double ToDouble(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToDouble(provider);
        }

        public short ToInt16(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToInt16(provider);
        }

        public int ToInt32(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToInt32(provider);
        }

        public long ToInt64(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToInt64(provider);
        }

        public sbyte ToSByte(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToSByte(provider);
        }

        public float ToSingle(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToSingle(provider);
        }

        public string ToString(IFormatProvider provider)
        {
            return MaterializeStringValue.ToString(provider);
        }

        public object ToType(Type conversionType, IFormatProvider provider)
        {
            if (conversionType.IsEnum)
                return Enum.Parse(conversionType, MaterializeStringValue);

            return ((IConvertible)MaterializeStringValue).ToType(conversionType, provider);
        }

        public ushort ToUInt16(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToUInt16(provider);
        }

        public uint ToUInt32(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToUInt32(provider);
        }

        public ulong ToUInt64(IFormatProvider provider)
        {
            return ((IConvertible)MaterializeStringValue).ToUInt64(provider);
        }

        public bool StartsWithOrdinalIgnoreCase(LazyStringValue prefix)
        {
            if (prefix.Size > Size)
                return false;

            return CompareToOrdinalIgnoreCase(this.Buffer, prefix.Size,
                       prefix.Buffer, prefix.Size) == 0;
        }

        public void Truncate(int size)
        {
            _size = size;
            _length = -1;
            _string = null;
        }
    }
}

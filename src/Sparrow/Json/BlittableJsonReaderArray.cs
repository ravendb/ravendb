using System;
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Runtime.CompilerServices;
using Sparrow.Json.Parsing;

namespace Sparrow.Json
{
    public sealed unsafe class BlittableJsonReaderArray : BlittableJsonReaderBase, IEnumerable<object>, IDisposable
    {
        private const string RootArrayHolderPropertyName = "_";
        internal static readonly StringSegment RootArrayHolderPropertyNameSegment = RootArrayHolderPropertyName;

        private readonly int _count;
        private readonly byte* _metadataPtr;
        private readonly byte* _dataStart;
        private readonly long _currentOffsetSize;

        // arrays up to this length cache their items in an array indexed by the item position,
        // larger ones use a dictionary, so accessing a few items of a big array won't allocate a cache for all of them
        private const int MaxLengthForCacheByIndex = 128;
        private (object, BlittableJsonToken)[] _cacheByIndex;
        private Dictionary<int, (object, BlittableJsonToken)> _cache;

        public DynamicJsonArray Modifications;

        public BlittableJsonReaderObject Parent => _parent;

        internal void ArrayIsRoot() => IsRoot = true;
        internal bool IsRoot { get; private set; }

        public BlittableJsonReaderArray(int pos, BlittableJsonReaderObject parent, BlittableJsonToken type)
            : base(parent._context)
        {
            _parent = parent;

            _count = parent.ReadVariableSizeInt(pos, out var arraySizeOffset);

            _dataStart = parent.BasePointer + pos;
            _metadataPtr = _dataStart + arraySizeOffset;

            // analyze main object type and it's offset and propertyIds flags
            _currentOffsetSize = ProcessTokenOffsetFlags(type);
        }

        public byte* DataStart => _dataStart;
        public int Length => _count;

        /// <returns>The view of the blittable that the positions of the items are relative to</returns>
        internal BlittableJsonReaderObject.View GetView(out int offsetSize)
        {
            AssertContextNotDisposed();

            offsetSize = (int)_currentOffsetSize;
            return _parent.GetView();
        }

        public override string ToString()
        {
            if (_parent._mem == null)
                return "Disposed";

            AssertContextNotDisposed();

            using (var memoryStream = RecyclableMemoryStreamFactory.GetRecyclableStream())
            {
                var tw = new AsyncBlittableJsonTextWriter(_context, memoryStream);
                try
                {
                    tw.WriteValue(BlittableJsonToken.StartArray, this);
                    tw.FlushAsync().AsTask().ConfigureAwait(false).GetAwaiter().GetResult();
                    memoryStream.Position = 0;

                    return new StreamReader(memoryStream).ReadToEnd();
                }
                finally
                {
                    tw.DisposeAsync().AsTask().ConfigureAwait(false).GetAwaiter().GetResult();
                }
            }
        }

        public void BlittableValidation()
        {
            AssertContextNotDisposed();
            _parent?.BlittableValidation();
        }

        public BlittableJsonReaderArray Clone(BlittableJsonDocumentBuilder.UsageMode usageMode = BlittableJsonDocumentBuilder.UsageMode.None)
        {
            return Clone(_context, usageMode);
        }
        
        public BlittableJsonReaderArray Clone(JsonOperationContext context, BlittableJsonDocumentBuilder.UsageMode usageMode = BlittableJsonDocumentBuilder.UsageMode.None)
        {
            AssertContextNotDisposed();

            var arrayHolder = IsRoot && Modifications == null
                ? _parent.Clone(context) 
                : context.ReadObject(new DynamicJsonValue { [RootArrayHolderPropertyName] = this }, "array holder", usageMode);
            
            return GetRootArrayFromParent(arrayHolder);
        }
        
        public BlittableJsonReaderArray CloneForConcurrentRead(JsonOperationContext externalContext)
        {
            // when we read a blittable we do also some allocations and use context's path cache (e.g. InsertionOrderProperties, ReadStringLazily, GetPropertyByIndex)
            // we cannot use internal BlittableJsonReaderBase._context for that purpose since it must not be used concurrently
            // we have to provide external context that will be used for that purpose during the read action
            // note that we don't copy the blittable data but still read from the original pointer
            AssertContextNotDisposed(externalContext);
            
            var parent = _parent.CloneForConcurrentRead(externalContext);
            return GetRootArrayFromParent(parent);
        }

        private static BlittableJsonReaderArray GetRootArrayFromParent(BlittableJsonReaderObject parent)
        {
            if (parent.TryGet(RootArrayHolderPropertyNameSegment, out BlittableJsonReaderArray array) == false)
                throw new InvalidOperationException("Couldn't find array");

            array.ArrayIsRoot();
            return array;
        }

        public void Dispose()
        {
            AssertContextNotDisposed();

            // this is required only in cases that we get a BlittableJsonReaderArray, which is an only child of an BlittableJsonReaderObject and we lose track of it's parent,
            // like in BlittableJsonDocumentBuilder.CreateArrayReader.
            if (IsRoot)
                _parent?.Dispose();
        }

        public BlittableJsonToken GetArrayType()
        {
            AssertContextNotDisposed();
            var blittableJsonToken = (BlittableJsonToken)(*(_metadataPtr + _currentOffsetSize)) & TypesMask;
            Debug.Assert(blittableJsonToken != 0);
            return blittableJsonToken;
        }

        public object this[int index] => GetValueTokenTupleByIndex(index).Item1;

        public int BinarySearch(string key, StringComparison comparison)
        {
            AssertContextNotDisposed();
            int min = 0;
            int max = Length - 1;

            while (min <= max)
            {
                int mid = (min + max) >> 1;
                var current = GetStringByIndex(mid);
                var result = string.Compare(key, current, comparison);
                if (result == 0)
                {
                    return mid;
                }
                else if (result < 0)
                {
                    max = mid - 1;
                }
                else
                {
                    min = mid + 1;
                }
            }
            return ~(((min + max) >> 1) + 1);
        }

        public T GetByIndex<T>(int index)
        {
            AssertContextNotDisposed();
            var obj = GetValueTokenTupleByIndex(index).Item1;
            BlittableJsonReaderObject.ConvertType(obj, out T result);
            return result;
        }

        public string GetStringByIndex(int index)
        {
            AssertContextNotDisposed();
            var obj = GetValueTokenTupleByIndex(index).Item1;
            if (obj == null)
                return null;

            if (obj is LazyStringValue lazyStringValue)
                return (string)lazyStringValue;
            if (obj is LazyCompressedStringValue lazyCompressedStringValue)
                return lazyCompressedStringValue;
            BlittableJsonReaderObject.ConvertType(obj, out string result);
            return result;
        }

        public void AddItemsToStream<T>(ManualBlittableJsonDocumentBuilder<T> writer) where T : struct, IUnmanagedWriteBuffer
        {
            AssertContextNotDisposed();
            for (var i = 0; i < _count; i++)
            {
                var (value, token) = GetValueTokenTupleByIndex(i);
                writer.WriteValue(ProcessTokenTypeFlags(token), value);
            }
        }

        public (object, BlittableJsonToken) GetValueTokenTupleByIndex(int index)
        {
            AssertContextNotDisposed();

            // try get value from cache, works only with Blittable types, other objects are not stored for now
            if (NoCache == false && TryGetFromCache(index, out (object, BlittableJsonToken) result))
                return result;

            if (index >= _count || index < 0)
                throw new IndexOutOfRangeException($"Cannot access index {index} when our size is {_count}");

            var itemMetadataStartPtr = _metadataPtr + index * (_currentOffsetSize + 1);
            var offset = ReadNumber(itemMetadataStartPtr, _currentOffsetSize);
            var token = *(itemMetadataStartPtr + _currentOffsetSize);
            result = (
                _parent.GetObject((BlittableJsonToken)token,(int)(_dataStart - _parent.BasePointer - offset), out bool isBlittableJsonReader), 
                (BlittableJsonToken)token & TypesMask
            );

            if (isBlittableJsonReader)
            {
                ((BlittableJsonReaderBase)result.Item1).NoCache = NoCache;
                if (NoCache == false)
                    AddToCache(index, result);
            }
            return result;
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private bool TryGetFromCache(int index, out (object, BlittableJsonToken) result)
        {
            var cacheByIndex = _cacheByIndex;
            if (cacheByIndex != null)
            {
                if ((uint)index < (uint)cacheByIndex.Length)
                {
                    result = cacheByIndex[index];
                    return result.Item1 != null;
                }

                result = default;
                return false;
            }

            if (_cache != null)
                return _cache.TryGetValue(index, out result);

            result = default;
            return false;
        }

        private void AddToCache(int index, (object, BlittableJsonToken) result)
        {
            if (_count <= MaxLengthForCacheByIndex)
            {
                // small arrays get a cache indexed directly by the item position, so we don't pay for dictionary growth and hashing
                _cacheByIndex ??= new (object, BlittableJsonToken)[_count];
                _cacheByIndex[index] = result;
                return;
            }

            _cache ??= new Dictionary<int, (object, BlittableJsonToken)>();
            _cache[index] = result;
        }

        public BlittableJsonArrayEnumerator Items
        {
            get
            {
                AssertContextNotDisposed();
                return new BlittableJsonArrayEnumerator(this);
            }
        }

        public struct BlittableJsonArrayEnumerator : IEnumerator<object>, IEnumerable<object>
        {
            private readonly BlittableJsonReaderArray _reader;
            private int _counter;

            public BlittableJsonArrayEnumerator(BlittableJsonReaderArray reader)
            {
                _reader = reader;
                _counter = -1;
            }

            public bool MoveNext()
            {
                _counter++;
                return _counter < _reader._count;
            }

            public void Reset()
            {
                _counter = -1;
            }

            public object Current { get { return _reader[_counter]; } }

            object IEnumerator.Current => Current;

            public void Dispose() {}

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public IEnumerator<object> GetEnumerator()
            {
                return Enumerate();
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            IEnumerator IEnumerable.GetEnumerator()
            {
                return Enumerate();
            }

            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public BlittableJsonArrayEnumerator Enumerate()
            {
                return this;
            }
        }


        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        IEnumerator<object> IEnumerable<object>.GetEnumerator()
        {
            return GetEnumerator();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        IEnumerator IEnumerable.GetEnumerator()
        {
            return GetEnumerator();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        BlittableJsonArrayEnumerator GetEnumerator()
        {
            AssertContextNotDisposed();

            return new BlittableJsonArrayEnumerator(this);
        }

        public override bool Equals(object obj)
        {
            AssertContextNotDisposed();

            if (ReferenceEquals(null, obj))
                return false;

            if (ReferenceEquals(this, obj))
                return true;

            if (obj is BlittableJsonReaderArray array)
                return Equals(array);

            return false;
        }

        public bool Equals(BlittableJsonReaderArray other)
        {
            AssertContextNotDisposed();

            if (_count != other._count)
                return false;

            for (int i = 0; i < _count; i++)
            {
                var x = this[i];
                var y = other[i];

                if (x == null && y == null)
                    continue;

                if ((x?.Equals(y) ?? false) == false)
                    return false;
            }

            return true;
        }

        public override int GetHashCode()
        {
            AssertContextNotDisposed();
            return _count;
        }

        public void EnsureArrayModifiable()
        {
            Modifications ??= new DynamicJsonArray(this);
            Modifications.SkipOriginalArray = true;
        }
    }
}

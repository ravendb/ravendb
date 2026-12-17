using System;
using System.Runtime.CompilerServices;
using Sparrow.Collections;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Blittable
{
    public class BlittableBufferPoolingTests(ITestOutputHelper output) : NoDisposalNeeded(output)
    {
        [RavenFact(RavenTestCategory.Memory)]
        public void PropertyBuffersAreReusableUntilTheBuilderReturnsThemToTheGlobalPool()
        {
            int limit = 64 * 1024 / Unsafe.SizeOf<AbstractBlittableJsonDocumentBuilder.PropertyTag>();
            Assert.Equal(limit, PropertyListPool.RoundTrip(limit));
            Assert.Equal(0, PropertyListPool.RoundTrip(limit + 1));
        }

        private sealed class PropertyListPool : AbstractBlittableJsonDocumentBuilder
        {
            public static int RoundTrip(int capacity)
            {
                ListCache<PropertyTag> cache = new();
                FastList<PropertyTag> list = new(capacity) { default };
                cache.Return(ref list);
                Assert.Null(list);

                // A sibling object in the same document should reuse even a wide buffer.
                list = cache.Allocate();
                Assert.Empty(list);
                Assert.Equal(capacity, list.Capacity);
                cache.Return(ref list);

                cache.TrimForPooling();
                list = cache.Allocate();
                Assert.Empty(list);
                return list.Capacity;
            }
        }

        [RavenFact(RavenTestCategory.Memory)]
        public void ClearingACachedSortReleasesOnlyOversizedBuffers()
        {
            int limit = 64 * 1024 / IntPtr.Size;
            CachedProperties.CachedSort sort = new();
            sort.Sorting.Capacity = limit;
            sort.Sorting.Add(new CachedProperties.PropertyPosition(null, 0));
            sort.Clear();
            Assert.Empty(sort.Sorting);
            Assert.Equal(limit, sort.Sorting.Capacity);

            sort.Sorting.Capacity = limit + 1;
            sort.Sorting.Add(new CachedProperties.PropertyPosition(null, 0));
            sort.Clear();
            Assert.Empty(sort.Sorting);
            Assert.Equal(0, sort.Sorting.Capacity);
        }

        [RavenFact(RavenTestCategory.Memory)]
        public void RebuildingAWideObjectAfterResetPreservesValues()
        {
            using JsonOperationContext context = JsonOperationContext.ShortTermSingleUse();
            const int width = 17000;
            for (int round = 0; round < 2; round++)
            {
                DynamicJsonValue data = new();
                for (int i = width - 1; i >= 0; i--)
                    data["key/" + i] = i + round;

                using (BlittableJsonReaderObject doc = context.ReadObject(data, "wide"))
                {
                    Assert.Equal(width, doc.Count);
                    Assert.True(doc.TryGet("key/0", out int first));
                    Assert.True(doc.TryGet("key/16999", out int last));
                    Assert.Equal(round, first);
                    Assert.Equal(width - 1 + round, last);
                }

                context.CachedProperties.ClearRenew();
            }
        }
    }
}

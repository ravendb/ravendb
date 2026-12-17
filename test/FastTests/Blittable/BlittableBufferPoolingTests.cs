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
        public void SortingAWideObjectDoesNotAllocateAPositionPerProperty()
        {
            using JsonOperationContext context = JsonOperationContext.ShortTermSingleUse();
            int width = 64 * 1024 / IntPtr.Size + 1;
            FastList<AbstractBlittableJsonDocumentBuilder.PropertyTag> properties = new(width);
            for (int i = width - 1; i >= 0; i--)
            {
                var name = context.CachedProperties.GetProperty(context.GetLazyString($"key/{i:D5}"));
                properties.Add(new AbstractBlittableJsonDocumentBuilder.PropertyTag(name));
            }

            long before = GC.GetAllocatedBytesForCurrentThread();
            context.CachedProperties.Sort(properties);
            long allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            // Even a single entry per name would exceed this allowance on both 32- and 64-bit processes.
            Assert.True(allocated < 64 * 1024, $"Sorting {width} properties allocated {allocated} bytes");
            Assert.Equal(width, properties.Count);
            for (int i = 0; i < width; i++)
                Assert.Equal(width - i - 1, properties[i].Property.PropertyId);
        }

        [RavenFact(RavenTestCategory.Memory)]
        public void WideObjectsKeepTheLastDuplicateValueAndCanBeReadAgain()
        {
            using JsonOperationContext context = JsonOperationContext.ShortTermSingleUse();
            const int width = 17000;
            for (int round = 0; round < 2; round++)
            {
                DynamicJsonValue data = new();
                for (int i = width - 1; i >= 0; i--)
                    data["key/" + i] = i;
                data["key/15"] = -1;
                data["key/15"] = -2 - round;

                using var doc = context.ReadObject(data, "duplicates");
                Assert.Equal(width, doc.Count);
                Assert.True(doc.TryGet("key/15", out int value));
                Assert.Equal(-2 - round, value);
                Assert.True(doc.TryGet("key/16", out int adjacent));
                Assert.Equal(16, adjacent);
            }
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

using System;
using System.Reflection;
using Sparrow.Utils;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Sparrow
{
    public class TypeCacheTests : NoDisposalNeeded
    {
        public TypeCacheTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenTheory(RavenTestCategory.Core)]
        [InlineData(-1)]
        [InlineData(-1025)]
        [InlineData(int.MinValue)]
        [InlineData(1025)]
        public void PutAndTryGetHandleAnyTypeHashCode(int hashCode)
        {
            var cache = new TypeCache<string>(1000);
            var type = new TypeWithHashCode(typeof(TypeCacheTests), hashCode);

            Assert.False(cache.TryGet(type, out _));

            cache.Put(type, "value");

            Assert.True(cache.TryGet(type, out var result));
            Assert.Equal("value", result);
        }

        private sealed class TypeWithHashCode(Type delegatingType, int hashCode) : TypeDelegator(delegatingType)
        {
            public override int GetHashCode() => hashCode;
        }
    }
}

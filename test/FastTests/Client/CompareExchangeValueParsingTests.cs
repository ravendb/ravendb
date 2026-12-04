using System;
using System.Collections.Generic;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Operations.CompareExchange;
using Raven.Client.Json.Serialization.SystemTextJson;
using Raven.Client.Json.Serialization.SystemTextJson.Internal;
using Sparrow.Json;
using Sparrow.Json.Sync;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Client
{
    public class CompareExchangeValueParsingTests : NoDisposalNeeded
    {
        public CompareExchangeValueParsingTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.ClientApi | RavenTestCategory.CompareExchange)]
        public void SystemTextJsonReadsValuesLikeAnObjectHolder()
        {
            var conventions = new DocumentConventions { Serialization = new SystemTextJsonSerializationConventions() };

            using (var context = JsonOperationContext.ShortTermSingleUse())
            {
                AssertSameAsHolder<Item>(conventions, context, "{\"Name\":\"a\",\"Count\":2,\"Tags\":[\"x\",\"y\"],\"Status\":\"Done\",\"Price\":1.25}");
                AssertSameAsHolder<Item>(conventions, context, "null");
                AssertSameAsHolder<List<Item>>(conventions, context, "[{\"Name\":\"a\"},{\"Name\":\"b\",\"Count\":3}]");
                AssertSameAsHolder<int[]>(conventions, context, "[1,2,3]");
                AssertSameAsHolder<decimal>(conventions, context, "12.5");
                AssertSameAsHolder<DateTime>(conventions, context, "\"2026-01-02T03:04:05.0000000Z\"");
                AssertSameAsHolder<Guid>(conventions, context, "\"6f9619ff-8b86-d011-b42d-00cf4fc964ff\"");
                AssertSameAsHolder<Status>(conventions, context, "\"Done\"");
                AssertSameAsHolder<Status?>(conventions, context, "null");
                AssertSameAsHolder<Dictionary<string, object>>(conventions, context, "{\"a\":1,\"b\":{\"c\":\"d\"},\"e\":[1,\"f\"]}");
                AssertSameAsHolder<object>(conventions, context, "{\"Name\":\"a\",\"Nested\":{\"Count\":1}}");
                AssertSameAsHolder<Item>(conventions, context, "{\"Name\":\"with-metadata\"}", ",\"@metadata\":{\"@expires\":\"2030-01-01T00:00:00.0000000Z\"}");
            }
        }

        [RavenFact(RavenTestCategory.ClientApi | RavenTestCategory.CompareExchange)]
        public void SystemTextJsonValuesGoThroughTheEntityDeserializationConvention()
        {
            var serialization = new SystemTextJsonSerializationConventions();
            var defaultDeserializer = new SystemTextJsonBlittableEntitySerializer(serialization);
            var requestedTypes = new List<Type>();
            serialization.DeserializeEntityFromBlittable = (type, json) =>
            {
                requestedTypes.Add(type);
                return defaultDeserializer.EntityFromJsonStream(type, json);
            };
            var conventions = new DocumentConventions { Serialization = serialization };

            using (var context = JsonOperationContext.ShortTermSingleUse())
            using (var raw = context.Sync.ReadForMemory("{\"Object\":{\"Name\":\"a\",\"Count\":2}}", "compare-exchange-value"))
            {
                var item = CompareExchangeValueResultParser<Item>.DeserializeObject(raw, conventions);

                Assert.Equal("a", item.Name);
                Assert.Equal(2, item.Count);
                Assert.NotEmpty(requestedTypes);
            }
        }

        private static void AssertSameAsHolder<T>(DocumentConventions conventions, JsonOperationContext context, string objectJson, string extraMembers = "")
        {
            using var raw = context.Sync.ReadForMemory($"{{\"Object\":{objectJson}{extraMembers}}}", "compare-exchange-value");

            var expected = conventions.Serialization.DefaultConverter.FromBlittable<Holder<T>>(raw).Object;
            var actual = ((SystemTextJsonSerializationConventions)conventions.Serialization).DeserializeMember<T>(raw, "Object");

            var expectedJson = conventions.Serialization.DefaultConverter.ToBlittable(new Holder<T> { Object = expected }, context).ToString();
            var actualJson = conventions.Serialization.DefaultConverter.ToBlittable(new Holder<T> { Object = actual }, context).ToString();

            Assert.Equal(expectedJson, actualJson);
            if (objectJson != "null")
                Assert.NotEqual("{\"Object\":null}", actualJson);
        }

        private sealed class Holder<T>
        {
            public T Object { get; set; }
        }

        private sealed class Item
        {
            public string Name { get; set; }
            public int Count { get; set; }
            public List<string> Tags { get; set; }
            public Status Status { get; set; }
            public decimal Price { get; set; }
        }

        private enum Status
        {
            Open,
            Done
        }
    }
}

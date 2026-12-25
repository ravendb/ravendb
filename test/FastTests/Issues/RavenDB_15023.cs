using System;
using System.Collections.Generic;
using Raven.Client.Documents.Conventions;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Issues
{
    public partial class RavenDB_15023 : NoDisposalNeeded
    {
        public RavenDB_15023(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Core)]
        public void CanSwitchDefaultComparerInTheDictionary()
        {
            using (var context = JsonOperationContext.ShortTermSingleUse())
            {
                var djv = new DynamicJsonValue
                {
                    [nameof(MyClass.RegularDictionary)] = new DynamicJsonValue
                    {
                        ["Key1"] = "Value1",
                        ["Key2"] = "Value2",
                    },
                    [nameof(MyClass.InterfaceDictionary)] = new DynamicJsonValue
                    {
                        ["Key1"] = "Value1",
                        ["Key2"] = "Value2",
                    },
                    [nameof(MyClass.RegularDictionaryWithAttribute)] = new DynamicJsonValue
                    {
                        ["Key1"] = "Value1",
                        ["Key2"] = "Value2",
                    },
                    [nameof(MyClass.InterfaceDictionaryWithAttribute)] = new DynamicJsonValue
                    {
                        ["Key1"] = "Value1",
                        ["Key2"] = "Value2",
                    },
                };

                var json = context.ReadObject(djv, "item");

                var myClass = ReadMyClass(json);

                Assert.Equal(StringComparer.Ordinal, GetComparer(myClass.RegularDictionary));
                Assert.Equal(StringComparer.Ordinal, GetComparer(myClass.InterfaceDictionary));
                Assert.Equal(StringComparer.InvariantCultureIgnoreCase, GetComparer(myClass.RegularDictionaryWithAttribute));
                Assert.Equal(StringComparer.OrdinalIgnoreCase, GetComparer(myClass.InterfaceDictionaryWithAttribute));

                myClass = DocumentConventions.Default.Serialization.DefaultConverter.FromBlittable<MyClass>(json);

                var dictionary = new Dictionary<string, object>();

                Assert.Equal(GetComparer(dictionary), GetComparer(myClass.RegularDictionary));
                Assert.Equal(GetComparer(dictionary), GetComparer(myClass.InterfaceDictionary));
                Assert.Equal(StringComparer.InvariantCultureIgnoreCase, GetComparer(myClass.RegularDictionaryWithAttribute));
                Assert.Equal(StringComparer.OrdinalIgnoreCase, GetComparer(myClass.InterfaceDictionaryWithAttribute));
            }
        }

        private static IEqualityComparer<TType> GetComparer<TType>(IDictionary<TType, object> dictionary)
        {
            return ((Dictionary<TType, object>)dictionary).Comparer;
        }

        [BlittableJsonDeserializer]
        private static partial MyClass ReadMyClass(BlittableJsonReaderObject json);

        private class MyClass
        {
            public Dictionary<string, object> RegularDictionary { get; set; }

            public IDictionary<string, object> InterfaceDictionary { get; set; }

            [JsonDeserializationStringDictionary(StringComparison.InvariantCultureIgnoreCase)]
            public Dictionary<string, object> RegularDictionaryWithAttribute { get; set; }

            [JsonDeserializationStringDictionary(StringComparison.OrdinalIgnoreCase)]
            public IDictionary<string, object> InterfaceDictionaryWithAttribute { get; set; }
        }
    }
}


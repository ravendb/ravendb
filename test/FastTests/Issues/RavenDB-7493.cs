using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Client.Json.Serialization;
using Raven.Server.Json;
using Raven.Server.ServerWide;
using Raven.Server.Utils;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Issues
{
    public partial class RavenDB_7493 : NoDisposalNeeded
    {
        public RavenDB_7493(ITestOutputHelper output) : base(output)
        {
        }

        public class Foo
        {
            public string Bar = "";

            public List<string> ListOfStrings = new List<string>();
        }

        [BlittableJsonDeserializer]
        private static partial Foo ReadFoo(BlittableJsonReaderObject json);

        [RavenFact(RavenTestCategory.Core)]
        public void UseInitialValuesIfNotFoundOnJson()
        {
            using (var context = JsonOperationContext.ShortTermSingleUse())
            {
                var djv = new DynamicJsonValue();

                var emptyBlittable = context.ReadObject(djv, "goo");

                var obj = ReadFoo(emptyBlittable);

                Assert.Equal(string.Empty, obj.Bar);
                Assert.Equal(new List<string>(), obj.ListOfStrings);
            }
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Ensure_deserialization_routines_are_properly_created()
        {
            using (var context = JsonOperationContext.ShortTermSingleUse())
            {
                var djv = new DynamicJsonValue();

                var emptyBlittable = context.ReadObject(djv, "goo");

                var ea = new ExceptionAggregator("Could not create deserialization routines");

                foreach (var type in new []{ typeof(JsonDeserializationClient), typeof(JsonDeserializationCluster), typeof(JsonDeserializationServer) })
                {
                    foreach (var field in type.GetFields().Where(x => x.IsStatic))
                    {
                        var value = field.GetValue(null);

                        var func = value as Func<BlittableJsonReaderObject, object>;

                        if (func == null)
                            continue;

                        ea.Execute(() =>
                        {
                            try
                            {
                                func(emptyBlittable);
                            }
                            catch (Exception e) when (e.ToString().Contains("Failed to fetch property name")) // due to empty json we pass here, let's ignore it
                            {
                            }
                        });
                    }
                }

                foreach (var command in JsonDeserializationCluster.Commands.Values)
                {
                    ea.Execute(() =>
                    {
                        try
                        {
                            command(emptyBlittable);
                        }
                        catch (Exception e) when (e.ToString().Contains("Failed to fetch property name")) // due to empty json we pass here, let's ignore it
                        {
                        }
                    });
                }

                ea.ThrowIfNeeded();
            }
        }
    }
}


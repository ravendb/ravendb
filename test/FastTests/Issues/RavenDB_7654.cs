﻿using System;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Issues
{
    public partial class RavenDB_7654 : NoDisposalNeeded
    {
        public RavenDB_7654(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Core)]
        public void TimeSpanCanBeParsedFromStringIntAndDouble()
        {
            using (var context = JsonOperationContext.ShortTermSingleUse())
            {
                var ts = TimeSpan.FromMinutes(77);

                var djv = new DynamicJsonValue
                {
                    [nameof(Test.NotNullable)] = ts,
                    [nameof(Test.Nullable)] = ts
                };

                var json = context.ReadObject(djv, "json");

                var result = ReadTest(json);
                Assert.Equal(ts, result.NotNullable);
                Assert.Equal(ts, result.Nullable);

                djv = new DynamicJsonValue
                {
                    [nameof(Test.NotNullable)] = ts.TotalMilliseconds,
                    [nameof(Test.Nullable)] = (long)ts.TotalMilliseconds
                };

                json = context.ReadObject(djv, "json");

                result = ReadTest(json);
                Assert.Equal(ts, result.NotNullable);
                Assert.Equal(ts, result.Nullable);

                djv = new DynamicJsonValue
                {
                    [nameof(Test.NotNullable)] = ts.TotalMilliseconds,
                    [nameof(Test.Nullable)] = null
                };

                json = context.ReadObject(djv, "json");

                result = ReadTest(json);
                Assert.Equal(ts, result.NotNullable);
                Assert.Null(result.Nullable);
            }
        }

        [BlittableJsonDeserializer]
        private static partial Test ReadTest(BlittableJsonReaderObject json);

        private class Test
        {
            public TimeSpan? Nullable { get; set; }

            public TimeSpan NotNullable { get; set; }
        }
    }
}


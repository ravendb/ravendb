using System.IO;
using FastTests;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace SlowTests.Issues;

public class RavenDB_27758 : NoDisposalNeeded
{
    public RavenDB_27758(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Core)]
    public unsafe void ValidationRejectsPropertyIdEqualToNumberOfPropertyNames()
    {
        using var context = JsonOperationContext.ShortTermSingleUse();
        using var json = context.ReadObject(new DynamicJsonValue { ["A"] = true }, "test");

        var bytes = json.AsSpan().ToArray();

        // root metadata offset is the third byte from the end, the id follows the properties count and the value offset
        var idPosition = bytes[^3] + 2;
        Assert.Equal(0, bytes[idPosition]);
        bytes[idPosition] = 1; // there is one property name, so the only valid id is 0

        fixed (byte* p = bytes)
        {
            using var tampered = new BlittableJsonReaderObject(p, bytes.Length, context);
            Assert.Throws<InvalidDataException>(() => tampered.BlittableValidation());
        }
    }
}

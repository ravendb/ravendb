using System;
using Lucene.Net.Documents;
using Lucene.Net.Spatial.Prefix;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Issues;

public class RavenDB_27880(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    // The client writes a Lucene type in an index map (new Field(...)) as its own type only when its assembly has this token,
    // otherwise as an anonymous object, which the server fails to compile (CS0746). The fork signs its build only on Windows.
    [RavenTheory(RavenTestCategory.Lucene)]
    [InlineData(typeof(Field))]
    [InlineData(typeof(RecursivePrefixTreeStrategy))]
    public void LuceneAssembliesAreStrongNameSigned(Type type)
    {
        var token = type.Assembly.GetName().GetPublicKeyToken();
        Assert.Equal("85089178b9ac3181", Convert.ToHexString(token).ToLowerInvariant());
    }
}

using FastTests;
using Raven.Client.Documents.Operations.CdcSink;
using Tests.Infrastructure;
using Xunit;

namespace QuillTests;

public class OracleDefaultSchemaTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    // ODP.NET logs in as SCOTT for scott, and as Scott for both quoted forms
    [RavenTheory(RavenTestCategory.Quill)]
    [InlineData("Data Source=db:1521/PDB1;User Id=scott;Password=p", "SCOTT")]
    [InlineData("Data Source=db:1521/PDB1;User Id=\"Scott\";Password=p", "Scott")]
    [InlineData("Data Source=db:1521/PDB1;User Id='\"Scott\"';Password=p", "Scott")]
    public void DefaultSchema_IsTheLoginNameAsOracleReadsIt(string connectionString, string expected)
    {
        Assert.Equal(expected, CdcSinkDefaultSchema.Resolve("Oracle.ManagedDataAccess.Client", connectionString));
    }
}

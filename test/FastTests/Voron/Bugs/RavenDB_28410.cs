using FastTests.Voron.Tables;
using Tests.Infrastructure;
using Xunit;
using Xunit.Abstractions;

namespace FastTests.Voron.Bugs
{
    public class RavenDB_28410 : TableStorageTest
    {
        public RavenDB_28410(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.Voron)]
        public void DeletingTableFreesAllItsPages()
        {
            // the first table also creates the global page allocator, which stays
            CreateAndDeleteTable("first");

            var usedBefore = GetUsedSpace();

            CreateAndDeleteTable("second");

            Assert.Equal(usedBefore, GetUsedSpace());
        }

        private void CreateAndDeleteTable(string name)
        {
            using (var tx = Env.WriteTransaction())
            {
                DocsSchema.Create(tx, name, 16);

                tx.Commit();
            }

            using (var tx = Env.WriteTransaction())
            {
                tx.DeleteTable(name);

                tx.Commit();
            }
        }

        private long GetUsedSpace()
        {
            using (var tx = Env.ReadTransaction())
                return Env.GenerateReport(tx).DataFile.UsedSpaceInBytes;
        }
    }
}

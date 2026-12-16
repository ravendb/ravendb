using Raven.Server.Documents.Indexes;
using Raven.Server.Documents.Indexes.Static;
using Sparrow.Json;
using Sparrow.Server.Json.Sync;
using Voron.Exceptions;

namespace Raven.Server.Storage.Schema.Updates.CoraxIndex;

public sealed class From62000 : ISchemaUpdate
{
    public int From => 62_000;

    public int To => 80_000;

    public SchemaUpgrader.StorageType StorageType => SchemaUpgrader.StorageType.CoraxIndex;

    public bool Update(UpdateStep step)
    {
        using (var context = JsonOperationContext.ShortTermSingleUse())
        using (var stream = MapIndexDefinition.GetIndexDefinitionStream(step.ReadTx.LowLevelTransaction.Environment, step.ReadTx))
        using (var reader = context.Sync.ReadForDisk(stream, "index/def"))
        {
            if (MapIndexDefinition.ReadVersion(reader) < IndexDefinitionBaseServerSide.IndexVersion.UseNonExistingPostingList_61)
                throw new SchemaErrorException("Backward compatibility is not supported for Corax indexes created on versions before RavenDB 6.2. Please reset the index.");
        }

        return true;
    }
}

namespace Raven.Server.Storage.Schema.Updates.LuceneIndex;

public sealed class From62000 : ISchemaUpdate
{
    public int From => 62_000;

    public int To => 80_000;

    public SchemaUpgrader.StorageType StorageType => SchemaUpgrader.StorageType.LuceneIndex;

    public bool Update(UpdateStep step)
    {
        return true;
    }
}

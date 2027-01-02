namespace Raven.Server.Storage.Schema.Updates.Configuration._80000;

public sealed class From50000 : ISchemaUpdate
{
    public int From => 50_000;
    public int To => 80_000;
    public SchemaUpgrader.StorageType StorageType => SchemaUpgrader.StorageType.Configuration;

    public bool Update(UpdateStep step)
    {
        // RavenDB-28445: new raw data sections of tables have indirect pages. Nothing changes here; the new version keeps
        // older versions, which cannot read indirect pages, from opening the storage.
        return true;
    }
}

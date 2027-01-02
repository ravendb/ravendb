namespace Raven.Server.Storage.Schema.Updates.Server._80000;

public class From71000 : ISchemaUpdate
{
    public int From => 71_000;
    public int To => 80_000;
    public SchemaUpgrader.StorageType StorageType => SchemaUpgrader.StorageType.Server;

    public bool Update(UpdateStep step)
    {
        // RavenDB-28454: the etag indexes have delete buffers, created empty on first use. 
        // RavenDB-28445: new raw data sections have indirect pages. 
        // Nothing changes here; the new version keeps older versions, which read neither, from opening the storage.
        return true;
    }
}

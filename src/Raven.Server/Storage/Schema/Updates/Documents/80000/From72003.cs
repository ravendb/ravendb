namespace Raven.Server.Storage.Schema.Updates.Documents._80000;

public class From72003 : ISchemaUpdate
{
    public int From => 72_003;
    public int To => 80_000;
    public SchemaUpgrader.StorageType StorageType => SchemaUpgrader.StorageType.Documents;

    public bool Update(UpdateStep step)
    {
        // RavenDB-28454: the etag indexes have delete buffers, created empty on first use. 
        // RavenDB-28445: new raw data sections have indirect pages.
        // Nothing changes here; the new version keeps older versions, which read neither, from opening the storage.
        return true;
    }
}

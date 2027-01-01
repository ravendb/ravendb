namespace Raven.Server.Storage.Schema.Updates.Documents._80000;

public class From72003 : ISchemaUpdate
{
    public int From => 72_003;
    public int To => 80_000;
    public SchemaUpgrader.StorageType StorageType => SchemaUpgrader.StorageType.Documents;

    public bool Update(UpdateStep step)
    {
        // RavenDB-28454: the etag indexes have delete buffers. They are created empty on first use, so nothing changes here;
        // the new version keeps older versions, which do not read the buffers, from opening the storage.
        return true;
    }
}

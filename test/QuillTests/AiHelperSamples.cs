using Raven.Client.Documents.Operations.CdcSink;

namespace QuillTests;

/// Shared sample configs and internal-API response envelopes for AI-Helper tests. Envelopes are serialized
/// through RavenDB conventions to match the wire shape the internal service produces.
internal static class AiHelperSamples
{
    public static CdcSinkConfiguration BuildCdcConfig() => new()
    {
        Name = "shop-cdc",
        ConnectionStringName = "src",
        Tables =
        [
            new CdcSinkTableConfig
            {
                CollectionName = "Orders",
                SourceTableSchema = "public",
                SourceTableName = "orders",
                PrimaryKeyColumns = ["id"],
                Columns =
                [
                    new CdcColumnMapping { Column = "id", Name = "Id", Type = CdcColumnType.Default },
                    new CdcColumnMapping { Column = "data", Name = "Data", Type = CdcColumnType.Json },
                ],
                EmbeddedTables =
                [
                    new CdcSinkEmbeddedTableConfig
                    {
                        SourceTableName = "order_lines",
                        PropertyName = "Lines",
                        Type = CdcSinkRelationType.Array,
                        PrimaryKeyColumns = ["line_id"],
                        JoinColumns = ["order_id"],
                        Columns = [new CdcColumnMapping { Column = "line_id", Name = "LineId", Type = CdcColumnType.Default }],
                    },
                ],
                LinkedTables =
                [
                    new CdcSinkLinkedTableConfig
                    {
                        SourceTableName = "customers",
                        PropertyName = "Customer",
                        JoinColumns = ["customer_id"],
                        LinkedCollectionName = "Customers",
                    },
                ],
            },
        ],
        Postgres = new CdcSinkPostgresSettings { PublicationName = "pub", SlotName = "slot" },
    };
}

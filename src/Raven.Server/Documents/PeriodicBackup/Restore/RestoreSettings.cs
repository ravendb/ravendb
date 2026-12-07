using System.Collections.Generic;
using Raven.Client.Documents.Subscriptions;
using Raven.Client.ServerWide;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Server.Documents.PeriodicBackup.Restore
{
    public sealed class RestoreSettings
    {
        public RestoreSettings()
        {
            DatabaseValues = new Dictionary<string, BlittableJsonReaderObject>();
            Subscriptions = new Dictionary<string, SubscriptionState>();
        }

        public static string SettingsFileName = "Settings.json";

        public static string SmugglerValuesFileName = "SmugglerValues.ravendump";

        public DatabaseRecord DatabaseRecord { get; set; }

        public Dictionary<string, BlittableJsonReaderObject> DatabaseValues { get; set; }

        public Dictionary<string, SubscriptionState> Subscriptions;

        public SnapshotSize SnapshotSize { get; set; }
    }

    public sealed class SnapshotSize : IDynamicJson
    {
        public long DocumentsPhysicalSizeInBytes { get; set; }

        public long DocumentsAllocatedSizeInBytes { get; set; }

        public long IndexesPhysicalSizeInBytes { get; set; }

        public long IndexesAllocatedSizeInBytes { get; set; }

        public DynamicJsonValue ToJson()
        {
            return new DynamicJsonValue
            {
                [nameof(DocumentsPhysicalSizeInBytes)] = DocumentsPhysicalSizeInBytes,
                [nameof(DocumentsAllocatedSizeInBytes)] = DocumentsAllocatedSizeInBytes,
                [nameof(IndexesPhysicalSizeInBytes)] = IndexesPhysicalSizeInBytes,
                [nameof(IndexesAllocatedSizeInBytes)] = IndexesAllocatedSizeInBytes
            };
        }
    }
}

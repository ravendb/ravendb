using System;
using System.Collections.Generic;
using System.Linq;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations;
using Raven.Client.Documents.Operations.Expiration;
using Raven.Client.Documents.Operations.Revisions;
using Raven.Client.ServerWide;
using Raven.Server.Extensions;
using Raven.Server.ServerWide.Commands.Indexes;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Integration.Benchmark.Json;

/// <summary>
/// JSON written the way RavenDB writes it, for the deserializer benchmarks to read.
/// </summary>
internal static class JsonPayloads
{
    public const int NumberOfIndexes = 10;

    public static BlittableJsonReaderObject PutResult(JsonOperationContext context)
    {
        return context.ReadObject(new DynamicJsonValue
        {
            [nameof(Raven.Client.Documents.Commands.Batches.PutResult.Id)] = "orders/830-A",
            [nameof(Raven.Client.Documents.Commands.Batches.PutResult.ChangeVector)] = "A:2568-F9I6Egqwm0Kz+K0oFVIR9Q, B:2568-tzAmD+8F5EKIYSQ5x6DPlg"
        }, "put-result");
    }

    public static BlittableJsonReaderObject Indexes(JsonOperationContext context)
    {
        return context.ReadObject(new DynamicJsonValue
        {
            [nameof(GetIndexesResponse.Results)] = new DynamicJsonArray(IndexDefinitions().Select(definition => definition.ToJson()))
        }, "indexes");
    }

    public static BlittableJsonReaderObject DatabaseRecord(JsonOperationContext context)
    {
        DatabaseRecord record = new DatabaseRecord("Northwind")
        {
            Topology = new DatabaseTopology
            {
                Members = new List<string> { "A", "B", "C" },
                ReplicationFactor = 3
            },
            Settings = new Dictionary<string, string>
            {
                ["Indexing.MapBatchSize"] = "512",
                ["Databases.QueryTimeoutInSec"] = "60",
                ["Storage.TempPath"] = "/var/lib/ravendb/temp"
            },
            Indexes = IndexDefinitions().ToDictionary(definition => definition.Name),
            Revisions = new RevisionsConfiguration
            {
                Default = new RevisionsCollectionConfiguration { MinimumRevisionsToKeep = 5 },
                Collections = new Dictionary<string, RevisionsCollectionConfiguration>
                {
                    ["Orders"] = new RevisionsCollectionConfiguration { MinimumRevisionAgeToKeep = TimeSpan.FromDays(7) }
                }
            },
            Expiration = new ExpirationConfiguration { Disabled = false, DeleteFrequencyInSec = 60 },
            ConflictSolverConfig = new ConflictSolver { ResolveToLatest = true }
        };

        return DocumentConventions.Default.Serialization.DefaultConverter.ToBlittable(record, context);
    }

    public static BlittableJsonReaderObject PutIndexCommand(JsonOperationContext context)
    {
        PutIndexCommand command = new PutIndexCommand(IndexDefinitions()[0], "Northwind", "benchmark",
            new DateTime(2026, 12, 18, 0, 0, 0, DateTimeKind.Utc), "raft/1", 3, IndexDeploymentMode.Parallel);

        return context.ReadObject(command.ToJson(context), "put-index-command");
    }

    private static IndexDefinition[] IndexDefinitions()
    {
        IndexDefinition[] definitions = new IndexDefinition[NumberOfIndexes];
        for (int i = 0; i < definitions.Length; i++)
        {
            definitions[i] = new IndexDefinition
            {
                Name = $"Orders/ByCompany/{i}",
                Maps = new HashSet<string>
                {
                    "from order in docs.Orders select new { order.Company, order.Employee, Total = order.Lines.Sum(l => l.Quantity * l.PricePerUnit) }"
                },
                Reduce = i % 2 == 0
                    ? "from result in results group result by result.Company into g select new { Company = g.Key, Employee = (string)null, Total = g.Sum(x => x.Total) }"
                    : null,
                Fields = new Dictionary<string, IndexFieldOptions>
                {
                    ["Company"] = new IndexFieldOptions { Storage = FieldStorage.Yes, Indexing = FieldIndexing.Exact },
                    ["Total"] = new IndexFieldOptions { Storage = FieldStorage.No, TermVector = FieldTermVector.WithPositionsAndOffsets }
                },
                Configuration = new IndexConfiguration { ["Indexing.MapBatchSize"] = "128" },
                AdditionalSources = new Dictionary<string, string> { ["Helpers"] = "public static class Helpers { }" },
                Priority = IndexPriority.Normal,
                LockMode = IndexLockMode.Unlock
            };
        }

        return definitions;
    }
}

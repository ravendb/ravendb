using System.Collections.Generic;
using System.IO;
using System.IO.Compression;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using FastTests;
using Raven.Server.Documents;
using Raven.Server.Documents.Handlers.Debugging.DebugPackage;
using Raven.Server.Documents.Handlers.Debugging.DebugPackage.Analyzers.Issues;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_25806 : NoDisposalNeeded
{
    private const string DatabaseName = "aaa";
    private const string TombstonesStateEntry = DatabaseName + "/admin.tombstones.state.json";

    public RavenDB_25806(ITestOutputHelper output) : base(output)
    {
    }

    [RavenFact(RavenTestCategory.Debug)]
    public void DebugPackageAnalyzerReportsWhenTheNumberOfBlockedTombstonesIsEstimated()
    {
        using MemoryStream debugPackageStream = GetPackageWithBlockedTombstones(
            "SlowTests.Data.RavenDB_14548.debug-package - Node [A].zip", out string estimatedIdentifier, out string exactIdentifier);

        DebugPackageReport packageReport = new DebugPackageAnalyzer(debugPackageStream).Analyze();

        List<DetectedIssue> issues = packageReport.ForNode("A").DetectedIssues.DatabaseIssues[DatabaseName]
            .Where(x => x.Title.StartsWith("Blocking"))
            .ToList();

        Assert.Equal(2, issues.Count);

        DetectedIssue estimatedIssue = Assert.Single(issues, x => x.Title.Contains($"'{estimatedIdentifier}'"));
        Assert.Contains("There are approximately 1500 tombstones (the count is estimated) that are blocked", estimatedIssue.Description);

        // a package created by a server that does not report the flag is treated as exact
        DetectedIssue exactIssue = Assert.Single(issues, x => x.Title.Contains($"'{exactIdentifier}'"));
        Assert.Contains("There are 2500 tombstones that are blocked", exactIssue.Description);
        Assert.DoesNotContain("estimated", exactIssue.Description);
    }

    private static MemoryStream GetPackageWithBlockedTombstones(string packageResourceName, out string estimatedIdentifier, out string exactIdentifier)
    {
        estimatedIdentifier = null;
        exactIdentifier = null;

        var result = new MemoryStream();

        using (var source = new ZipArchive(typeof(RavenDB_25806).Assembly.GetManifestResourceStream(packageResourceName), ZipArchiveMode.Read))
        using (var target = new ZipArchive(result, ZipArchiveMode.Create, leaveOpen: true))
        {
            foreach (ZipArchiveEntry entry in source.Entries)
            {
                using Stream entryStream = entry.Open();
                using Stream targetStream = target.CreateEntry(entry.FullName).Open();

                if (entry.FullName != TombstonesStateEntry)
                {
                    entryStream.CopyTo(targetStream);
                    continue;
                }

                JsonObject state = JsonNode.Parse(entryStream).AsObject();
                JsonArray subscriptions = state[nameof(TombstoneCleaner.TombstonesState.PerSubscriptionInfoExtended)].AsArray();
                Assert.True(subscriptions.Count >= 2);

                estimatedIdentifier = BlockTombstones(subscriptions[0].AsObject(), numberOfTombstones: 1500, estimated: true);
                exactIdentifier = BlockTombstones(subscriptions[1].AsObject(), numberOfTombstones: 2500, estimated: null);
                Assert.NotEqual(estimatedIdentifier, exactIdentifier);

                using var writer = new Utf8JsonWriter(targetStream);
                state.WriteTo(writer);
            }
        }

        Assert.NotNull(estimatedIdentifier);

        result.Position = 0;
        return result;
    }

    private static string BlockTombstones(JsonObject subscription, long numberOfTombstones, bool? estimated)
    {
        subscription[nameof(TombstoneCleaner.TombstonesState.SubscriptionInfoExtended.NumberOfTombstoneLeft)] = numberOfTombstones;
        subscription[nameof(TombstoneCleaner.TombstonesState.SubscriptionInfoExtended.Types)][nameof(TombstoneCleaner.TombstonesState.TombstoneTypes.Documents)] = numberOfTombstones;

        if (estimated.HasValue)
            subscription[nameof(TombstoneCleaner.TombstonesState.SubscriptionInfoExtended.Estimated)] = estimated.Value;

        return subscription[nameof(TombstoneCleaner.TombstonesState.SubscriptionInfo.Identifier)].GetValue<string>();
    }
}

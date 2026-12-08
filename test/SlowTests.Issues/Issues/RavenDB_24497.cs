using System;
using System.IO;
using System.Text;
using System.Threading.Tasks;
using FastTests;
using Raven.Client.Documents;
using Raven.Client.ServerWide.Operations.Logs;
using Raven.Tests.Core.Utils.Entities;
using Sparrow.Logging;
using Sparrow.Server.Exceptions;
using Sparrow.Server.Logging;
using Tests.Infrastructure;
using Xunit;

namespace SlowTests.Issues;

public class RavenDB_24497(ITestOutputHelper output) : RavenTestBase(output)
{
    [RavenFact(RavenTestCategory.Logging)]
    public void FatalDoesNotThrowWhenStandardErrorWriteFails()
    {
        var logger = new RavenLogger(NLog.LogManager.CreateNullLogger());

        var originalError = Console.Error;
        Console.SetError(new FailingTextWriter());
        try
        {
            Assert.Null(Record.Exception(() => logger.Fatal("message")));
            Assert.Null(Record.Exception(() => logger.Fatal("message", new InvalidOperationException())));
        }
        finally
        {
            Console.SetError(originalError);
        }
    }

    [RavenMultiplatformFact(RavenTestCategory.Logging | RavenTestCategory.Voron, RavenArchitecture.AllX64)]
    public async Task ProcessSurvivesDiskFullInTransactionMergerWhenStandardErrorWriteFails()
    {
        using var store = GetDocumentStore();
        var database = await GetDatabase(store.Database);

        var diskIsFull = true;
        database.DocumentsStorage.Environment.ForTestingPurposesOnly().ModifyNewLowLevelTransaction = t => t.ActionToCallJustBeforeWritingToJournal = () =>
        {
            if (diskIsFull)
                throw new DiskFullException("simulated");
        };

        await SetLogsMinLevel(store, LogLevel.Fatal);
        var originalError = Console.Error;
        Console.SetError(new FailingTextWriter());
        try
        {
            Assert.ThrowsAny<Exception>(() => Store(store, "users/1"));
            diskIsFull = false;

            var mergerIsFaulted = Assert.ThrowsAny<Exception>(() => Store(store, "users/2"));
            Assert.Contains("simulated", mergerIsFaulted.ToString());
        }
        finally
        {
            Console.SetError(originalError);
            await SetLogsMinLevel(store, LogLevel.Off);
        }
    }

    private static Task SetLogsMinLevel(IDocumentStore store, LogLevel minLevel)
    {
        return store.Maintenance.Server.SendAsync(new SetLogsConfigurationOperation(new SetLogsConfigurationOperation.LogsConfiguration(minLevel)));
    }

    private static void Store(IDocumentStore store, string id)
    {
        using var session = store.OpenSession();
        session.Store(new User(), id);
        session.SaveChanges();
    }

    private sealed class FailingTextWriter : TextWriter
    {
        public override Encoding Encoding => Encoding.UTF8;

        public override void Write(char value) => throw new IOException("No space left on device");
    }
}

using FastTests;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Raven.Client.Documents;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Quill.Hosting;
using Raven.Quill.AiHelper;
using Raven.Quill.Contracts;
using Raven.Quill.Infrastructure;
using Raven.Quill.Licensing;
using Raven.Quill.Wizard;
using Xunit;
using static Raven.Server.Utils.MetricCacher.Keys;

[assembly: AssemblyFixture(typeof(QuillTests.E2E.Fixtures.SharedApplianceReaper))]

namespace QuillTests.E2E.Fixtures;

public class QuillCollectionHost : IAsyncLifetime
{
    private QuillHost? _host;

    internal async Task<QuillHost> GetAsync(Func<Task<QuillHost>> factory) => _host ??= await factory();

    public virtual ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public virtual async ValueTask DisposeAsync()
    {
        if (_host is not null)
            await _host.DisposeAsync();   // once, at collection end
    }
}

public abstract class QuillTestBase : RavenTestBase
{
    private readonly QuillCollectionHost? _collection;

    protected QuillTestBase(ITestOutputHelper output, QuillCollectionHost? collection = null) : base(output)
    {
        _collection = collection;
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();

        // A collection host is built once by the first test in the collection and reused across it (tests in a
        // collection run serially), then disposed by the fixture — its server, and every app database on it, with it.
        if (_collection is not null)
        {
            Host = await _collection.GetAsync(() => NewHostAsync(longLived: true));
            LicenseStats.Reset();
            return;
        }

        Host = await SharedAppliance.GetAsync(() => BuildHostCoreAsync(longLived: true));
        LicenseStats.Reset();
    }

    /// The shared host — the appliance under test. Most tests use this.
    protected QuillHost Host { get; set; } = null!;

    /// The license usage double every host is built with; a test sets its payload or flips it to an outage.
    internal StubLicenseStatsProvider LicenseStats => Host.Services.GetRequiredService<StubLicenseStatsProvider>();

    protected virtual Task<QuillHost> NewHostAsync(
        Action<ApplianceOptions>? configure = null, Action<IServiceCollection>? configureServices = null,
        string setupPackagePath = "", bool seedChatConnectionString = true, bool longLived = false) =>
        BuildHostCoreAsync(configure, configureServices, setupPackagePath, seedChatConnectionString, longLived);

    private async Task<QuillHost> BuildHostCoreAsync(
        Action<ApplianceOptions>? configure = null, Action<IServiceCollection>? configureServices = null,
        string setupPackagePath = "", bool seedChatConnectionString = true, bool longLived = false)
    {
        var server = GetNewServer(new ServerCreationOptions { RegisterForDisposal = false });
        var config = GetDocumentStore(new Options
        {
            Server = server,
            ModifyDatabaseName = _ => "quill-config",
            ModifyDocumentStore = s => s.Conventions.FindCollectionName = QuillConventions.FindCollectionName,
        });

        if (longLived)
            CreatedStores.TryRemove(config);

        return await QuillHost.CreateAsync(server, config,
            setupPackagePath: setupPackagePath, configure: configure,
            configureServices: services =>
            {
                StubLicenseUsage(services);
                configureServices?.Invoke(services);
            },
            seedChatConnectionString: seedChatConnectionString);
    }

    // The test servers carry no Quill license, so usage is answered by a stub; license reads still go to the server.
    private static void StubLicenseUsage(IServiceCollection services)
    {
        services.RemoveAll<ILicenseStatsProvider>();
        services.AddSingleton<StubLicenseStatsProvider>(sp =>
            new StubLicenseStatsProvider(new LicenseStatsProvider(sp.GetRequiredService<IAiHelperClient>())));
        services.AddSingleton<ILicenseStatsProvider>(sp => sp.GetRequiredService<StubLicenseStatsProvider>());
    }


    private protected async Task<QuillApp> NewAppAsync(QuillHost? host = null, string? cdcTaskName = null)
    {
        var slug = "app-" + Guid.NewGuid().ToString("N");
        host ??= Host;

        var cdc = AiHelperSamples.BuildCdcConfig();
        cdc.Name = cdcTaskName ?? $"{slug}-cdc";
        cdc.SkipInitialLoad = true;

        using var session = host.Config.OpenAsyncSession();
        await session.StoreAsync(
            new WizardState
            {
                Provider = "Npgsql",
                SourceConnectionString = "Host=localhost;Database=src",
                LastMapConfiguration = cdc,
            },
            WizardState.DocumentIdFor(slug));
        await session.SaveChangesAsync();

        await host.ProvisionAsync(new ProvisionRequest(slug, slug));

        var store = GetQuillDocumentStore(slug, host);

        var app = new QuillApp(this, host, store, slug);
        return app;
    }

    private protected async Task<QuillApp> NewAppAsyncWithoutCdc(QuillHost? host = null)
    {
        var slug = "app-" + Guid.NewGuid().ToString("N");
        host ??= Host;

        using var session = host.Config.OpenAsyncSession();
        await session.StoreAsync(
            new WizardState
            {
                Provider = "Npgsql",
                SourceConnectionString = "Host=localhost;Database=src",
                LastMapConfiguration = null,
            },
            WizardState.DocumentIdFor(slug));
        await session.SaveChangesAsync();

        await host.ProvisionAsync(new ProvisionRequest(slug, slug));

        var store = GetQuillDocumentStore(slug, host);

        var app = new QuillApp(this, host, store, slug);
        return app;
    }

    // The source database of a test app does not exist, so its CDC task records an error each time it tries to connect.
    private protected static async Task<IReadOnlyList<CdcError>> WaitForCdcErrorsAsync(QuillApp app)
    {
        var errors = await WaitForPredicateAsync(e => e.Count > 0, app.GetCdcErrorsAsync, timeout: 30_000, interval: 200);
        if (errors.Count == 0)
            throw new TimeoutException($"no CDC error recorded for '{app.Slug}' within 30s");

        return errors;
    }

    // A disabled task records nothing more and keeps the errors it has, so the list stops changing.
    private protected static async Task DisableCdcOnceItHasErrorsAsync(QuillApp app)
    {
        await WaitForCdcErrorsAsync(app);
        await app.DisableCdcAsync();
    }

    protected IDocumentStore GetQuillDocumentStore(string slug, QuillHost host) => GetDocumentStore(new Options
    {
        ModifyDatabaseName = _ => slug,
        Server = host.Server,
        DeleteDatabaseOnDispose = false,
        ModifyDocumentStore = s => s.Conventions.FindCollectionName = QuillConventions.FindCollectionName,
    });
}

internal static class SharedAppliance
{
    private static QuillHost? _host;
    private static readonly SemaphoreSlim Gate = new(1, 1);

    public static async Task<QuillHost> GetAsync(Func<Task<QuillHost>> build)
    {
        if (_host is not null)
            return _host;

        await Gate.WaitAsync();
        try
        {
            return _host ??= await build();
        }
        finally
        {
            Gate.Release();
        }
    }

    public static async ValueTask DisposeAsync()
    {
        var host = Interlocked.Exchange(ref _host, null);
        if (host is not null)
            await host.DisposeAsync();
    }
}

public sealed class SharedApplianceReaper : IAsyncLifetime
{
    public ValueTask InitializeAsync() => ValueTask.CompletedTask;
    public ValueTask DisposeAsync() => SharedAppliance.DisposeAsync();
}

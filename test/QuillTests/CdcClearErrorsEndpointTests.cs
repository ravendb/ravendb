using System.Net;
using QuillTests.E2E.Fixtures;
using Raven.Client.Documents.Operations.CdcSink;
using Raven.Quill.Auth;
using Raven.Server.Documents.TasksErrors;
using Tests.Infrastructure;
using Xunit;

namespace QuillTests;

public class CdcClearErrorsEndpointTests(ITestOutputHelper output) : QuillTestBase(output)
{
    [RavenFact(RavenTestCategory.Quill)]
    public async Task CdcClearErrors_empties_the_error_list_of_a_disabled_task_and_leaves_it_disabled()
    {
        await using var app = await NewAppAsync();
        await DisableCdcOnceItHasErrorsAsync(app);

        await app.ClearCdcErrorsAsync();

        Assert.Empty(await app.GetCdcErrorsAsync());

        var cdc = await app.GetCdcAsync();
        Assert.True(cdc.Configuration.Disabled);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task CdcClearErrors_removes_the_errors_a_running_task_had()
    {
        await using var app = await NewAppAsync();

        var before = await WaitForCdcErrorsAsync(app);
        var newestBefore = before.Max(e => e.CreatedAt);

        await app.ClearCdcErrorsAsync();

        // The task keeps failing, so new errors may already be there. None of the old ones may be.
        var after = await app.GetCdcErrorsAsync();
        Assert.DoesNotContain(after, e => e.CreatedAt <= newestBefore);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task CdcClearErrors_leaves_the_errors_of_other_apps()
    {
        await using var cleared = await NewAppAsync();
        await using var other = await NewAppAsync();
        await DisableCdcOnceItHasErrorsAsync(cleared);
        await DisableCdcOnceItHasErrorsAsync(other);

        await cleared.ClearCdcErrorsAsync();

        Assert.Empty(await cleared.GetCdcErrorsAsync());
        Assert.NotEmpty(await other.GetCdcErrorsAsync());
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task CdcClearErrors_leaves_the_errors_of_other_tasks_in_the_same_database()
    {
        await using var app = await NewAppAsync();
        await app.DisableCdcAsync();
        var appTask = (await app.GetCdcAsync()).Configuration;

        var otherTask = AiHelperSamples.BuildCdcConfig();
        otherTask.Name = "other-cdc";
        otherTask.ConnectionStringName = appTask.ConnectionStringName;
        otherTask.Disabled = true;
        await app.Store.Maintenance.SendAsync(new AddCdcSinkOperation(otherTask));

        // Both tasks are disabled, so nothing else is recorded while we check.
        var storage = (await Databases.GetDocumentDatabaseInstanceFor(Host.Server, app.Store)).TaskErrorsStorage;
        StoreError(storage, appTask.Name);
        StoreError(storage, otherTask.Name);

        await app.ClearCdcErrorsAsync();

        Assert.Empty(storage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, appTask.Name));
        Assert.Single(storage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, otherTask.Name));
    }

    private static void StoreError(TaskErrorsStorage storage, string taskName)
    {
        storage.StoreProcessError(TaskCategory.CdcSink, new TaskProcessError
        {
            TaskName = taskName,
            Error = "sync failed",
            Step = TaskErrorStep.Extraction,
            CreatedAt = DateTime.UtcNow
        });

        Assert.NotEmpty(storage.ReadProcessErrorsOfTask(TaskCategory.CdcSink, taskName));
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task CdcClearErrors_escapes_special_characters_in_the_task_name()
    {
        const string taskName = "orders & crm #1 + 100% a=b";
        await using var app = await NewAppAsync(cdcTaskName: taskName);
        await DisableCdcOnceItHasErrorsAsync(app);
        Assert.Contains(await app.GetCdcErrorsAsync(), error => error.TaskName == taskName);

        await app.ClearCdcErrorsAsync();

        Assert.Empty(await app.GetCdcErrorsAsync());
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task CdcClearErrors_succeeds_when_there_is_nothing_to_clear()
    {
        await using var app = await NewAppAsync();
        await DisableCdcOnceItHasErrorsAsync(app);
        await app.ClearCdcErrorsAsync();

        await app.ClearCdcErrorsAsync();

        Assert.Empty(await app.GetCdcErrorsAsync());
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task CdcClearErrors_returns_404_when_no_cdc()
    {
        await using var app = await NewAppAsync();

        await app.DeleteCdcAsync();

        var ex = await Assert.ThrowsAsync<QuillHttpException>(() => app.ClearCdcErrorsAsync());
        Assert.Equal(HttpStatusCode.NotFound, ex.StatusCode);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task CdcClearErrors_returns_404_for_unknown_app()
    {
        var ex = await Assert.ThrowsAsync<QuillHttpException>(() => Host.ClearCdcErrorsAsync("does-not-exist"));
        Assert.Equal(HttpStatusCode.NotFound, ex.StatusCode);
    }

    [RavenFact(RavenTestCategory.Quill)]
    public async Task CdcClearErrors_requires_authentication()
    {
        // fresh client (not shared Host.Client) so other tests unaffected; auth runs before app lookup
        using var client = Host.Factory.CreateClient();
        client.DefaultRequestHeaders.Remove(ApiKeyAuthenticationHandler.HeaderName);

        var resp = await client.DeleteAsync(QuillRoutes.AppCdcErrors("my-app"));
        Assert.Equal(HttpStatusCode.Unauthorized, resp.StatusCode);
    }
}

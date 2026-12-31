using Raven.Client.Documents.Operations.AI;
using Sparrow.Json;
using Sparrow.Json.Sync;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Server.Documents.AI;

public class AiUsageCacheReportingTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    // The shapes below come from live responses, trimmed to the usage object: the first two from OpenAI's
    // Chat Completions, the third from an OpenAI-compatible router that also reports what it wrote to the cache.

    [RavenFact(RavenTestCategory.Ai)]
    public void A_provider_that_says_nothing_about_caching_leaves_both_counters_unknown()
    {
        var usage = UsageFrom("""
            { "prompt_tokens": 9, "completion_tokens": 2, "total_tokens": 11 }
            """);

        Assert.Equal(9, usage.PromptTokens);
        Assert.Null(usage.CachedTokens);
        Assert.Null(usage.CacheWriteTokens);
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void A_zero_the_provider_reported_is_kept_as_a_zero()
    {
        var usage = UsageFrom("""
            { "prompt_tokens": 9, "completion_tokens": 2, "total_tokens": 11,
              "prompt_tokens_details": { "cached_tokens": 0, "audio_tokens": 0 } }
            """);

        Assert.Equal(0, usage.CachedTokens);
        Assert.Null(usage.CacheWriteTokens);
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void Both_counters_are_kept_when_the_provider_reports_both()
    {
        var usage = UsageFrom("""
            { "prompt_tokens": 2048, "completion_tokens": 2, "total_tokens": 2050,
              "prompt_tokens_details": { "cached_tokens": 1024, "cache_write_tokens": 512 } }
            """);

        Assert.Equal(1024, usage.CachedTokens);
        Assert.Equal(512, usage.CacheWriteTokens);
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void Several_responses_of_one_request_are_summed()
    {
        var usage = new AiUsage();
        UpdateFrom(usage, """{ "prompt_tokens": 1, "prompt_tokens_details": { "cached_tokens": 10, "cache_write_tokens": 100 } }""");
        UpdateFrom(usage, """{ "prompt_tokens": 1, "prompt_tokens_details": { "cached_tokens": 5, "cache_write_tokens": 50 } }""");

        Assert.Equal(15, usage.CachedTokens);
        Assert.Equal(150, usage.CacheWriteTokens);
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void A_silent_response_does_not_erase_what_another_one_reported()
    {
        var usage = new AiUsage();
        UpdateFrom(usage, """{ "prompt_tokens": 1, "prompt_tokens_details": { "cached_tokens": 10 } }""");
        UpdateFrom(usage, """{ "prompt_tokens": 1 }""");

        Assert.Equal(10, usage.CachedTokens);
        Assert.Null(usage.CacheWriteTokens);
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void A_null_the_provider_sent_is_not_a_reported_zero()
    {
        var usage = UsageFrom("""
            { "prompt_tokens": 9, "prompt_tokens_details": { "cached_tokens": null } }
            """);

        Assert.Null(usage.CachedTokens);
    }

    private static AiUsage UsageFrom(string json)
    {
        var usage = new AiUsage();
        UpdateFrom(usage, json);
        return usage;
    }

    private static void UpdateFrom(AiUsage usage, string json)
    {
        using var context = JsonOperationContext.ShortTermSingleUse();
        using var blittable = context.Sync.ReadForMemory(json, "usage");

        usage.UpdateFrom(blittable);
    }
}

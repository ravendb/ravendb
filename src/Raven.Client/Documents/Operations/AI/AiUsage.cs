using System;
using Sparrow.Json;
using Sparrow.Json.Parsing;

namespace Raven.Client.Documents.Operations.AI;

/// <summary>
/// Tracks token usage for AI operations (prompt, completion, total and cached tokens).
/// </summary>
public class AiUsage : IDynamicJson
{
    /// <summary>Total number of tokens used in prompts.</summary>
    public long PromptTokens { get; set; }
    /// <summary>Total number of tokens produced by completions.</summary>
    public long CompletionTokens { get; set; }
    /// <summary>Total number of tokens used (prompt + completion).</summary>
    public long TotalTokens { get; set; }
    /// <summary>Number of tokens the provider served from its prompt cache. Null when the provider said nothing about caching.</summary>
    public long? CachedTokens { get; set; }
    /// <summary>Number of tokens the provider wrote into its prompt cache. Null when the provider said nothing about it.</summary>
    public long? CacheWriteTokens { get; set; }
    /// <summary>The part of the completion tokens used for reasoning by the model.</summary>
    public long ReasoningTokens { get; set; }

    internal void UpdateFrom(BlittableJsonReaderObject json)
    {
        json.TryGet("prompt_tokens", out long promptTokens);
        json.TryGet("completion_tokens", out long completionTokens);
        json.TryGet("total_tokens", out long totalTokens);

        PromptTokens += promptTokens;
        CompletionTokens += completionTokens;
        TotalTokens += totalTokens;

        if (json.TryGet("prompt_tokens_details", out BlittableJsonReaderObject promptDetails) && promptDetails != null)
        {
            if (promptDetails.TryGet("cached_tokens", out long? cachedTokens) && cachedTokens.HasValue)
                AddCachedTokens(cachedTokens.Value);

            if (promptDetails.TryGet("cache_write_tokens", out long? cacheWriteTokens) && cacheWriteTokens.HasValue)
                AddCacheWriteTokens(cacheWriteTokens.Value);
        }

        if (json.TryGet("completion_tokens_details", out BlittableJsonReaderObject completionTokensDetails) && completionTokensDetails != null)
        {
            if (completionTokensDetails.TryGet("reasoning_tokens", out long reasoningTokens))
            {
                ReasoningTokens += reasoningTokens;
            }
        }
    }

    internal void AddCachedTokens(long cachedTokens) => CachedTokens = (CachedTokens ?? 0) + cachedTokens;

    internal void AddCacheWriteTokens(long cacheWriteTokens) => CacheWriteTokens = (CacheWriteTokens ?? 0) + cacheWriteTokens;

    internal void Add(AiUsage other)
    {
        PromptTokens += other.PromptTokens;
        CompletionTokens += other.CompletionTokens;
        TotalTokens += other.TotalTokens;
        ReasoningTokens += other.ReasoningTokens;

        if (other.CachedTokens.HasValue)
            AddCachedTokens(other.CachedTokens.Value);

        if (other.CacheWriteTokens.HasValue)
            AddCacheWriteTokens(other.CacheWriteTokens.Value);
    }

    /// <summary>
    /// Serializes the usage counters to JSON structure.
    /// </summary>
    public DynamicJsonValue ToJson()
    {
        return new DynamicJsonValue
        {
            [nameof(PromptTokens)] = PromptTokens,
            [nameof(CompletionTokens)] = CompletionTokens,
            [nameof(TotalTokens)] = TotalTokens,
            [nameof(CachedTokens)] = CachedTokens,
            [nameof(CacheWriteTokens)] = CacheWriteTokens,
            [nameof(ReasoningTokens)] = ReasoningTokens
        };
    }

    internal static AiUsage GetUsageDifference(AiUsage current, AiUsage previous)
    {
        var previousTotalWithoutReasoning = (previous.CompletionTokens - previous.ReasoningTokens + previous.PromptTokens);
        return new AiUsage
        {
            PromptTokens = Math.Max(current.PromptTokens - previousTotalWithoutReasoning, 0), // in case the model gives us crappy results and current.PromptTokens - previousTotalWithoutReasoning < 0
            TotalTokens = Math.Max(current.TotalTokens - previousTotalWithoutReasoning, 0), // in case the model gives us crappy results and current.TotalTokens - previousTotalWithoutReasoning < 0
            CachedTokens = current.CachedTokens, // we don't want to subtract cached tokens, as they are only for the last response
            CacheWriteTokens = current.CacheWriteTokens, // same as the cached tokens above
            CompletionTokens = current.CompletionTokens, // we don't want to subtract completion tokens, as they are only for the last response
            ReasoningTokens = current.ReasoningTokens
        };
    }

    internal void Write(AsyncBlittableJsonTextWriter writer)
    {
        writer.WriteStartObject();

        writer.WritePropertyName(nameof(PromptTokens));
        writer.WriteInteger(PromptTokens);
        writer.WriteComma();
        
        writer.WritePropertyName(nameof(CompletionTokens));
        writer.WriteInteger(CompletionTokens);
        writer.WriteComma();
        
        writer.WritePropertyName(nameof(TotalTokens));
        writer.WriteInteger(TotalTokens);
        writer.WriteComma();
        
        writer.WritePropertyName(nameof(CachedTokens));
        if (CachedTokens.HasValue)
            writer.WriteInteger(CachedTokens.Value);
        else
            writer.WriteNull();
        writer.WriteComma();

        writer.WritePropertyName(nameof(CacheWriteTokens));
        if (CacheWriteTokens.HasValue)
            writer.WriteInteger(CacheWriteTokens.Value);
        else
            writer.WriteNull();
        writer.WriteComma();

        writer.WritePropertyName(nameof(ReasoningTokens));
        writer.WriteInteger(ReasoningTokens);
        writer.WriteEndObject();
    }

}

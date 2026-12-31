using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.AI;
using Raven.Client.Documents.Operations.AI;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.AI.Embeddings;
using Tests.Infrastructure;
using Xunit;

#pragma warning disable SKEXP0001

namespace FastTests.Server.Documents.AI;

public class RavenEmbeddingGeneratorTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    private const string Model = "text-embedding-3-small";

    [RavenFact(RavenTestCategory.Ai)]
    public async Task GenerateAsync_refuses_a_vector_of_another_length()
    {
        using var generator = new RavenEmbeddingGenerator(new FixedLengthGenerator(1024), OpenAiSettingsFor(dimensions: 1025));

        var error = await Assert.ThrowsAsync<EmbeddingsMismatchException>(
            () => generator.GenerateAsync(["a raven"]));

        Assert.Contains("returned a vector of 1024 dimensions while 1025 were requested", error.Message);
        Assert.Contains(Model, error.Message);
    }

    [RavenFact(RavenTestCategory.Ai)]
    public async Task GenerateAsync_returns_the_inner_result_untouched_when_the_length_matches()
    {
        var inner = new FixedLengthGenerator(256);
        using var generator = new RavenEmbeddingGenerator(inner, OpenAiSettingsFor(dimensions: 256));

        var embeddings = await generator.GenerateAsync(["a raven", "an espresso"]);

        Assert.Same(inner.LastResult, embeddings);
        Assert.Equal(2, embeddings.Count);
    }

    [RavenFact(RavenTestCategory.Ai)]
    public async Task GenerateAsync_refuses_a_batch_whichever_vector_is_wrong()
    {
        for (var position = 0; position < 3; position++)
        {
            using var generator = new RavenEmbeddingGenerator(new FixedLengthGenerator(64, shortenAt: position), OpenAiSettingsFor(dimensions: 64));

            await Assert.ThrowsAsync<EmbeddingsMismatchException>(
                () => generator.GenerateAsync(["first", "second", "third"]));
        }
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void GetService_hands_out_the_wrapper_and_not_the_generator_it_wraps()
    {
        using var generator = new RavenEmbeddingGenerator(new FixedLengthGenerator(256), OpenAiSettingsFor(dimensions: 256));

        Assert.Same(generator, generator.GetService(typeof(IEmbeddingGenerator<string, Embedding<float>>)));
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void The_check_is_added_where_a_length_was_asked_for()
    {
        Assert.IsType<RavenEmbeddingGenerator>(AiHelper.CreateEmbeddingService(OpenAi(dimensions: 256)));
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void A_connection_string_that_asks_for_no_length_keeps_its_own_generator()
    {
        var generator = AiHelper.CreateEmbeddingService(OpenAi(dimensions: null));

        Assert.NotNull(generator);
        Assert.IsNotType<RavenEmbeddingGenerator>(generator);
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void Ollama_is_kept_out_of_the_check_by_validation()
    {
        var connectionString = new AiConnectionString
        {
            Name = "ollama",
            ModelType = AiModelType.TextEmbeddings,
            OllamaSettings = new OllamaSettings("http://localhost:11434/", "nomic-embed-text") { Dimensions = 256 }
        };

        var error = Assert.Throws<InvalidOperationException>(() => AiHelper.CreateEmbeddingService(connectionString));

        Assert.Contains(nameof(OllamaSettings.Dimensions), error.Message);
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void Settings_without_a_requested_length_are_refused_by_the_constructor()
    {
        var settings = new OpenAiSettings { ApiKey = "no-call-is-made-with-this", Model = Model };

        var error = Assert.Throws<ArgumentException>(() => new RavenEmbeddingGenerator(new FixedLengthGenerator(256), settings));

        Assert.Contains(nameof(OpenAiSettings.Dimensions), error.Message);
    }

    private static OpenAiSettings OpenAiSettingsFor(int dimensions) => new()
    {
        ApiKey = "no-call-is-made-with-this",
        Model = Model,
        Dimensions = dimensions
    };

    private static AiConnectionString OpenAi(int? dimensions) => new()
    {
        Name = "openai",
        ModelType = AiModelType.TextEmbeddings,
        OpenAiSettings = new OpenAiSettings
        {
            ApiKey = "no-call-is-made-with-this",
            Model = Model,
            Dimensions = dimensions
        }
    };

    private sealed class FixedLengthGenerator(int length, int shortenAt = -1) : IEmbeddingGenerator<string, Embedding<float>>
    {
        public GeneratedEmbeddings<Embedding<float>> LastResult { get; private set; }

        public Task<GeneratedEmbeddings<Embedding<float>>> GenerateAsync(
            IEnumerable<string> values,
            EmbeddingGenerationOptions options = null,
            CancellationToken cancellationToken = default)
        {
            var embeddings = new GeneratedEmbeddings<Embedding<float>>();
            var pending = new List<string>(values);

            for (var i = 0; i < pending.Count; i++)
            {
                var size = i == shortenAt ? length - 1 : length;
                embeddings.Add(new Embedding<float>(new float[size]));
            }

            LastResult = embeddings;

            return Task.FromResult(embeddings);
        }

        public object GetService(Type serviceType, object serviceKey = null) => null;

        public void Dispose()
        {
        }
    }
}

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.AI;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Exceptions;
using Raven.Server.Documents.AI;
using Raven.Server.Documents.AI.Embeddings;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Server.Documents.AI;

#pragma warning disable SKEXP0001

public class EmbeddingDimensionsVerifierTests(ITestOutputHelper output) : NoDisposalNeeded(output)
{
    [RavenFact(RavenTestCategory.Ai)]
    public async Task A_shorter_vector_than_requested_is_refused()
    {
        using var generator = new EmbeddingDimensionsVerifier(new FixedLengthGenerator(1024), requestedDimensions: 1025);

        var error = await Assert.ThrowsAsync<EmbeddingDimensionsMismatchException>(
            () => generator.GenerateAsync(["a raven"]));

        Assert.Equal(1025, error.Requested);
        Assert.Equal(1024, error.Received);
        Assert.Contains("1025", error.Message);
        Assert.Contains("1024", error.Message);
    }

    [RavenFact(RavenTestCategory.Ai)]
    public async Task A_vector_of_the_requested_length_passes_through()
    {
        using var generator = new EmbeddingDimensionsVerifier(new FixedLengthGenerator(256), requestedDimensions: 256);

        var embeddings = await generator.GenerateAsync(["a raven", "an espresso"]);

        Assert.Equal(2, embeddings.Count);
        Assert.All(embeddings, e => Assert.Equal(256, e.Vector.Length));
    }

    [RavenFact(RavenTestCategory.Ai)]
    public async Task One_bad_vector_in_a_batch_is_enough_to_refuse_it()
    {
        using var generator = new EmbeddingDimensionsVerifier(new FixedLengthGenerator(64, shortenTheLast: true), requestedDimensions: 64);

        await Assert.ThrowsAsync<EmbeddingDimensionsMismatchException>(
            () => generator.GenerateAsync(["first", "second", "third"]));
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void The_check_is_added_where_a_length_was_asked_for()
    {
        Assert.IsType<EmbeddingDimensionsVerifier>(AiHelper.CreateEmbeddingService(OpenAi(dimensions: 256)));
    }

    [RavenFact(RavenTestCategory.Ai)]
    public void A_provider_that_is_never_told_a_length_keeps_its_own_generator()
    {
        Assert.IsNotType<EmbeddingDimensionsVerifier>(AiHelper.CreateEmbeddingService(OpenAi(dimensions: null)));
        Assert.IsNotType<EmbeddingDimensionsVerifier>(AiHelper.CreateEmbeddingService(Ollama()));
    }

    private static AiConnectionString OpenAi(int? dimensions) => new()
    {
        Name = "openai",
        ModelType = AiModelType.TextEmbeddings,
        OpenAiSettings = new OpenAiSettings
        {
            ApiKey = "no-call-is-made-with-this",
            Model = "text-embedding-3-small",
            Dimensions = dimensions
        }
    };

    private static AiConnectionString Ollama() => new()
    {
        Name = "ollama",
        ModelType = AiModelType.TextEmbeddings,
        OllamaSettings = new OllamaSettings("http://localhost:11434/", "nomic-embed-text")
    };

    private sealed class FixedLengthGenerator(int length, bool shortenTheLast = false) : IEmbeddingGenerator<string, Embedding<float>>
    {
        public Task<GeneratedEmbeddings<Embedding<float>>> GenerateAsync(
            IEnumerable<string> values,
            EmbeddingGenerationOptions options = null,
            CancellationToken cancellationToken = default)
        {
            var embeddings = new GeneratedEmbeddings<Embedding<float>>();
            var pending = new List<string>(values);

            for (var i = 0; i < pending.Count; i++)
            {
                var size = shortenTheLast && i == pending.Count - 1 ? length - 1 : length;
                embeddings.Add(new Embedding<float>(new float[size]));
            }

            return Task.FromResult(embeddings);
        }

        public object GetService(Type serviceType, object serviceKey = null) => null;

        public void Dispose()
        {
        }
    }
}

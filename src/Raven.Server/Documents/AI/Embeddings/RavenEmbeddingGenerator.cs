using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.AI;
using Raven.Client.Documents.Operations.AI;

namespace Raven.Server.Documents.AI.Embeddings;

internal sealed class RavenEmbeddingGenerator : DelegatingEmbeddingGenerator<string, Embedding<float>>
{
    private readonly string _model;
    private readonly int _requestedDimensions;

    public RavenEmbeddingGenerator(IEmbeddingGenerator<string, Embedding<float>> inner, OpenAiBaseSettings settings)
        : base(inner)
    {
        if (settings.Dimensions.HasValue == false)
            throw new ArgumentException($"'{nameof(settings.Dimensions)}' must be set", nameof(settings));

        // Azure routes by the deployment, not by Model
        _model = settings is AzureOpenAiSettings azure ? azure.DeploymentName : settings.Model;
        _requestedDimensions = settings.Dimensions.Value;
    }

    public override async Task<GeneratedEmbeddings<Embedding<float>>> GenerateAsync(
        IEnumerable<string> values,
        EmbeddingGenerationOptions options = null,
        CancellationToken cancellationToken = default)
    {
        GeneratedEmbeddings<Embedding<float>> embeddings = await base.GenerateAsync(values, options, cancellationToken).ConfigureAwait(false);

        foreach (Embedding<float> embedding in embeddings)
        {
            if (embedding.Dimensions != _requestedDimensions)
                throw new EmbeddingsMismatchException(
                    $"The embeddings model '{_model}' returned a vector of {embedding.Dimensions} dimensions while {_requestedDimensions} were requested.");
        }

        return embeddings;
    }
}

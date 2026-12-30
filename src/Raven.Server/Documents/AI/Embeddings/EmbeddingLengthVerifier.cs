using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.AI;
using Raven.Client.Exceptions;

namespace Raven.Server.Documents.AI.Embeddings;

// A provider can report success and still answer with another length: baai/bge-m3 returns 1024 floats for a requested 1025.
internal sealed class EmbeddingLengthVerifier(IEmbeddingGenerator<string, Embedding<float>> inner, string model, int requestedDimensions)
    : DelegatingEmbeddingGenerator<string, Embedding<float>>(inner)
{
    public override async Task<GeneratedEmbeddings<Embedding<float>>> GenerateAsync(
        IEnumerable<string> values,
        EmbeddingGenerationOptions options = null,
        CancellationToken cancellationToken = default)
    {
        GeneratedEmbeddings<Embedding<float>> embeddings = await base.GenerateAsync(values, options, cancellationToken).ConfigureAwait(false);

        foreach (Embedding<float> embedding in embeddings)
        {
            if (embedding.Dimensions != requestedDimensions)
                EmbeddingLengthMismatchException.Throw(model, requestedDimensions, embedding.Dimensions);
        }

        return embeddings;
    }
}

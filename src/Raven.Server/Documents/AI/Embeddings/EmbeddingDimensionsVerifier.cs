using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.AI;
using Raven.Client.Exceptions;

namespace Raven.Server.Documents.AI.Embeddings;

// A provider may answer with a vector of a length other than the one `Dimensions` asked for and
// still report success: baai/bge-m3 returns 1024 floats for a requested 1025. Such a vector is
// refused here, next to the provider, so it never reaches the index.
internal sealed class EmbeddingDimensionsVerifier(IEmbeddingGenerator<string, Embedding<float>> inner, int requestedDimensions)
    : IEmbeddingGenerator<string, Embedding<float>>
{
    public async Task<GeneratedEmbeddings<Embedding<float>>> GenerateAsync(
        IEnumerable<string> values,
        EmbeddingGenerationOptions options = null,
        CancellationToken cancellationToken = default)
    {
        var embeddings = await inner.GenerateAsync(values, options, cancellationToken).ConfigureAwait(false);

        foreach (var embedding in embeddings)
        {
            var received = embedding.Vector.Length;
            if (received != requestedDimensions)
                EmbeddingDimensionsMismatchException.Throw(requestedDimensions, received);
        }

        return embeddings;
    }

    public object GetService(Type serviceType, object serviceKey = null) => inner.GetService(serviceType, serviceKey);

    public void Dispose() => inner.Dispose();
}

using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.AI;
using Raven.Client.Exceptions;

namespace Raven.Server.Documents.AI.Embeddings;

// A provider may answer with a vector of a length other than the one it was asked for and still report success:
// baai/bge-m3 behind an OpenAI compatible endpoint returns 1024 floats for a requested 1025. The answer is refused
// here because this is the only place that sees both the length that was asked for and the one that came back.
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

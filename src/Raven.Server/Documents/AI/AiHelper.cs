using Microsoft.SemanticKernel.Embeddings;
using Microsoft.SemanticKernel;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.AI;
using Microsoft.Extensions.Logging;
using Raven.Client.Documents.Operations.AI;
using Raven.Server.Documents.AI.Embeddings;
using Raven.Server.Documents.ETL.Providers.AI;
using Raven.Server.Documents.ETL.Providers.AI.Extensions;
using Microsoft.SemanticKernel.Services;

namespace Raven.Server.Documents.AI;

public static class AiHelper
{
    [Experimental("SKEXP0001")]
    public static IEmbeddingGenerator<string, Embedding<float>> CreateEmbeddingService(AiConnectionString connectionString)
    {
        var kernelBuilder = Kernel.CreateBuilder();
        kernelBuilder.Configure(connectionString, withLogging: false);
        var kernel = kernelBuilder.Build();
        return WithDimensionsCheck(kernel.GetRequiredService<IEmbeddingGenerator<string, Embedding<float>>>(), connectionString);
    }

    [Experimental("SKEXP0001")]
    public static (IEmbeddingGenerator<string, Embedding<float>>, InMemoryLoggerProvider) CreateEmbeddingServicesForTest(EmbeddingsGenerationConfiguration configuration)
    {
        var (service, logger) = CreateAiServicesForTest<IEmbeddingGenerator<string, Embedding<float>>,EmbeddingsGenerationConfiguration>(configuration);

        return (WithDimensionsCheck(service, configuration.Connection), logger);
    }

    private static (TService, InMemoryLoggerProvider) CreateAiServicesForTest<TService, TConfig>(TConfig configuration)
        where TConfig : AbstractAiIntegrationConfiguration
        where TService : class, IEmbeddingGenerator<string, Embedding<float>>
    {
        var kernelBuilder = Kernel.CreateBuilder();
        kernelBuilder.Configure(configuration, withLogging: true);
        var kernel = kernelBuilder.Build();

        var llmService = kernel.GetRequiredService<TService>();
        var logger = (InMemoryLoggerProvider)kernel.GetRequiredService<ILoggerProvider>();

        return (llmService, logger);
    }

    private static IEmbeddingGenerator<string, Embedding<float>> WithDimensionsCheck(
        IEmbeddingGenerator<string, Embedding<float>> service, AiConnectionString connectionString)
    {
        var requested = GetRequestedDimensions(connectionString);

        return requested.HasValue
            ? new EmbeddingDimensionsVerifier(service, requested.Value)
            : service;
    }

    // Only the providers that are given a `dimensions` argument can disagree about the length.
    private static int? GetRequestedDimensions(AiConnectionString connectionString) => connectionString?.GetActiveProvider() switch
    {
        AiConnectorType.OpenAi => connectionString.OpenAiSettings?.Dimensions,
        AiConnectorType.AzureOpenAi => connectionString.AzureOpenAiSettings?.Dimensions,
        AiConnectorType.Google => connectionString.GoogleSettings?.Dimensions,
        _ => null
    };
}

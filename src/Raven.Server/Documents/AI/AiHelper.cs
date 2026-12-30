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
        return WithLengthCheck(kernel.GetRequiredService<IEmbeddingGenerator<string, Embedding<float>>>(), connectionString);
    }

    [Experimental("SKEXP0001")]
    public static (IEmbeddingGenerator<string, Embedding<float>>, InMemoryLoggerProvider) CreateEmbeddingServicesForTest(EmbeddingsGenerationConfiguration configuration)
    {
        var (service, logger) = CreateAiServicesForTest<IEmbeddingGenerator<string, Embedding<float>>,EmbeddingsGenerationConfiguration>(configuration);

        return (WithLengthCheck(service, configuration.Connection), logger);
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

    private static IEmbeddingGenerator<string, Embedding<float>> WithLengthCheck(
        IEmbeddingGenerator<string, Embedding<float>> service, AiConnectionString connectionString)
    {
        // OllamaSettings inherits Dimensions without ever being given one, so it must not be wrapped; it cannot be,
        // because OllamaSettings.ValidateFields rejects the field and the connection string is validated first.
        if (connectionString.GetActiveProviderInstance() is not OpenAiBaseSettings { Dimensions: > 0 } settings)
            return service;

        // Azure routes the request by the deployment, not by Model, so name the one that answered.
        string model = settings is AzureOpenAiSettings azure ? azure.DeploymentName : settings.Model;

        return new EmbeddingLengthVerifier(service, model, settings.Dimensions.Value);
    }
}

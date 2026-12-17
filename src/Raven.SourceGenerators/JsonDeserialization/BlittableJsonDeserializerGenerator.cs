using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Raven.SourceGenerators.JsonDeserialization;

/// <summary>
/// Writes the bodies of static partial methods marked with Sparrow.Json.BlittableJsonDeserializerAttribute:
/// <code>
/// [BlittableJsonDeserializer]
/// public static partial ConflictSolver ConflictSolver(BlittableJsonReaderObject json);
///
/// [BlittableJsonDeserializer]
/// private static partial void Fill(BlittableJsonReaderObject json, TimeSeriesEntry entry);
/// </code>
/// Each body reads the JSON with plain C#, calling the helpers of Sparrow.Json.JsonDeserializationBase.
/// </summary>
[Generator(LanguageNames.CSharp)]
public sealed class BlittableJsonDeserializerGenerator : IIncrementalGenerator
{
    private const string AttributeMetadataName = "Sparrow.Json.BlittableJsonDeserializerAttribute";

    /// <summary>The tracking name of the step that plans each [BlittableJsonDeserializer] method, for incrementality tests.</summary>
    public const string RootsStepName = "BlittableJsonDeserializerRoots";

    public void Initialize(IncrementalGeneratorInitializationContext context)
    {
        IncrementalValuesProvider<RootModel> roots = context.SyntaxProvider.ForAttributeWithMetadataName(
            AttributeMetadataName,
            static (node, _) => node is MethodDeclarationSyntax,
            static (attributeContext, token) => RootPlanner.Plan(attributeContext, token))
            .WithTrackingName(RootsStepName);

        IncrementalValueProvider<ImmutableArray<RootModel>> all = roots.Collect();

        context.RegisterSourceOutput(all, static (sourceContext, models) => JsonReaderEmitter.Emit(sourceContext, models));
    }
}

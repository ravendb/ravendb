using System.Collections.Immutable;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Raven.SourceGenerators.JsonDeserialization;

/// <summary>
/// Writes the bodies of static partial methods marked with Sparrow.Json.JsonDeserializerAttribute:
/// <code>
/// [JsonDeserializer]
/// public static partial ConflictSolver ConflictSolver(BlittableJsonReaderObject json);
///
/// [JsonDeserializer]
/// private static partial void FillTimeSeriesEntry(BlittableJsonReaderObject json, TimeSeriesEntry entry);
/// </code>
/// Each body reads the JSON the same way the routine JsonDeserializationBase used to build at runtime with expression trees
/// does, with plain C#. That routine is kept in FastTests as RuntimeJsonDeserializationRoutine, the reference the readers are tested against.
/// </summary>
[Generator(LanguageNames.CSharp)]
public sealed class JsonDeserializerGenerator : IIncrementalGenerator
{
    private const string AttributeMetadataName = "Sparrow.Json.JsonDeserializerAttribute";

    /// <summary>The tracking name of the step that plans each [JsonDeserializer] method, for incrementality tests.</summary>
    public const string RootsStepName = "JsonDeserializerRoots";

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

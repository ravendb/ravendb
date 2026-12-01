using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp.Syntax;

namespace Raven.Json.SourceGenerators
{
    [Generator]
    public sealed class JsonDeserializerGenerator : IIncrementalGenerator
    {
        private const string TriggerAttributeName = "Sparrow.Json.GenerateJsonDeserializersAttribute";

        internal static readonly DiagnosticDescriptor UnsupportedShape = new(
            id: "RVNJSON001",
            title: "Unsupported JSON deserialization shape",
            messageFormat: "Cannot generate a JSON deserializer for '{0}': {1}",
            category: "Raven.Json",
            defaultSeverity: DiagnosticSeverity.Error,
            isEnabledByDefault: true);

        public void Initialize(IncrementalGeneratorInitializationContext context)
        {
            var holders = context.SyntaxProvider.ForAttributeWithMetadataName(
                    TriggerAttributeName,
                    static (node, _) => node is ClassDeclarationSyntax,
                    static (ctx, _) => ctx.TargetSymbol.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat.WithGlobalNamespaceStyle(SymbolDisplayGlobalNamespaceStyle.Omitted)))
                .Collect();

            context.RegisterSourceOutput(holders.Combine(context.CompilationProvider), static (spc, input) =>
            {
                foreach (var holderName in input.Left.Distinct())
                {
                    var holder = input.Right.GetTypeByMetadataName(holderName);
                    if (holder == null)
                        continue;

                    var result = new DeserializerEmitter(holder, spc.CancellationToken).Emit();

                    foreach (var diagnostic in result.Diagnostics)
                        spc.ReportDiagnostic(diagnostic);

                    if (result.Source != null)
                        spc.AddSource(result.HintName, result.Source);
                }
            });
        }
    }
}

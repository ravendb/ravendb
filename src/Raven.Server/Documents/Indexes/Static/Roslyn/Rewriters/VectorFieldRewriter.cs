using System;
using System.Collections.Generic;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using NuGet.Packaging;
using Raven.Server.Documents.AI.Embeddings;
using Sparrow;

namespace Raven.Server.Documents.Indexes.Static.Roslyn.Rewriters;

/// <summary>
/// Rewrites method like:
/// FieldName = CreateVector(x.Textual)
/// into
/// FieldName = CreateVector("FieldName", x.Textual)
/// to provide a way to create dynamic field with vector
/// </summary>
internal sealed class VectorFieldRewriter(ReferencedCollectionsRetriever referencedCollectionsRetriever, CSharpSyntaxRewriter collectionNameRetriever, bool isMapReduce = false) : CSharpSyntaxRewriter(true)
{
    public bool HasVectorField { get; private set; }

    public readonly Dictionary<string, bool> IsLoadVectorPathConstantByField = new Dictionary<string, bool>();
    
    public override SyntaxNode VisitInvocationExpression(InvocationExpressionSyntax node)
    {
        var expression = node.Expression.ToString();
        switch (expression)
        {
            case $"this.{nameof(StaticIndexBase.CreateVector)}":
            case $"{nameof(StaticIndexBase.CreateVector)}":
                PortableExceptions.ThrowIf<NotSupportedException>(isMapReduce, $"The '{nameof(StaticIndexBase.CreateVector)}' method is not supported in map-reduce indexes.");
                
                return Rewrite();
            
            case $"this.{nameof(StaticIndexBase.LoadVector)}":
            case $"{nameof(StaticIndexBase.LoadVector)}":
                PortableExceptions.ThrowIf<NotSupportedException>(isMapReduce, $"The '{nameof(StaticIndexBase.LoadVector)}' method is not supported in map-reduce indexes.");
                
                IEnumerable<string> names = collectionNameRetriever switch
                {
                    _ when node.ArgumentList.Arguments.Count == 4 => [((LiteralExpressionSyntax)node.ArgumentList.Arguments[^1].Expression).ToString()[1..^1]],
                    CollectionNameRetriever cnr => cnr!.CollectionNames!,
                    CollectionNameRetrieverBase cnrb => cnrb.Collections.Select(n => n.CollectionName),
                    _ => throw new InvalidOperationException($"Unknown collection name retriever. Got: {collectionNameRetriever.GetType().FullName}.")
                };

                referencedCollectionsRetriever.CreateReferencedCollections();
                referencedCollectionsRetriever.ReferencedCollections.AddRange(names.Select(EmbeddingsHelper.GetEmbeddingDocumentCollectionName).Distinct());
                return Rewrite(node.ArgumentList.Arguments[0].Expression is LiteralExpressionSyntax { Token.Value: string });
        }

        return base.VisitInvocationExpression(node);

        SyntaxNode Rewrite(bool? isLoadVectorPathConstant = null)
        {
            var parent = GetAnonymousObjectMemberDeclaratorSyntax(node);
            var name = parent.NameEquals.Name.Identifier.Text;

            var identifier = SyntaxFactory.Literal(name);
            var variable = SyntaxFactory.LiteralExpression(SyntaxKind.StringLiteralExpression, identifier);

            var arguments = node.ArgumentList.Arguments.Insert(0, SyntaxFactory.Argument(variable));
            if (isLoadVectorPathConstant != null)
                IsLoadVectorPathConstantByField[name] = isLoadVectorPathConstant.Value && IsLoadVectorPathConstantByField.GetValueOrDefault(name, true);

            HasVectorField = true;
            return node.WithArgumentList(SyntaxFactory.ArgumentList(arguments));
        }
    }
    
    private static AnonymousObjectMemberDeclaratorSyntax GetAnonymousObjectMemberDeclaratorSyntax(SyntaxNode node)
    {
        var originalNode = node;

        while (node.Parent != null)
        {
            if (node.Parent is AnonymousObjectMemberDeclaratorSyntax anonymousObjectMemberDeclaratorSyntax)
                return anonymousObjectMemberDeclaratorSyntax;

            node = node.Parent;
        }

        throw new InvalidOperationException($"Could not extract vector field name from '{originalNode}'.");
    }
}

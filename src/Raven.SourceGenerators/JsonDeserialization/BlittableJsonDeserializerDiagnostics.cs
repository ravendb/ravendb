using System.Collections.Generic;
using Microsoft.CodeAnalysis;

namespace Raven.SourceGenerators.JsonDeserialization;

internal static class BlittableJsonDeserializerDiagnostics
{
    private const string Category = "JsonDeserialization";

    public static readonly DiagnosticDescriptor InvalidMethod = new(
        id: "RDBJSON001",
        title: "Invalid [BlittableJsonDeserializer] method",
        messageFormat: "Method '{0}' marked with [BlittableJsonDeserializer] must be a static partial method without a body that takes a BlittableJsonReaderObject and either returns a value or takes the object to fill, but {1}",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor InvalidContainingType = new(
        id: "RDBJSON002",
        title: "Invalid type around a [BlittableJsonDeserializer] method",
        messageFormat: "Type '{0}' contains a [BlittableJsonDeserializer] method, so it must be a non-generic partial class or struct",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor UnsupportedType = new(
        id: "RDBJSON003",
        title: "Type cannot be read from JSON",
        messageFormat: "Cannot generate a JSON reader for '{0}': {1}",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    public static readonly DiagnosticDescriptor InaccessibleMember = new(
        id: "RDBJSON004",
        title: "Member is not accessible from generated JSON reader",
        messageFormat: "Cannot generate a JSON reader for '{0}': {1}",
        category: Category,
        defaultSeverity: DiagnosticSeverity.Error,
        isEnabledByDefault: true);

    private static readonly Dictionary<string, DiagnosticDescriptor> ById = new()
    {
        [InvalidMethod.Id] = InvalidMethod,
        [InvalidContainingType.Id] = InvalidContainingType,
        [UnsupportedType.Id] = UnsupportedType,
        [InaccessibleMember.Id] = InaccessibleMember
    };

    public static DiagnosticDescriptor Get(string id) => ById[id];
}

using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.Text;
using Raven.SourceGenerators.Shared;

namespace Raven.SourceGenerators.JsonDeserialization;

// Everything the emitter needs, extracted from symbols in the transform step. These are plain records with no
// symbols in them, so the incremental pipeline can compare them and skip emission when nothing changed.

/// <summary>A static partial method marked with [BlittableJsonDeserializer].</summary>
/// <param name="TargetName">For a method that fills an object instead of returning one, the parameter that takes the object.</param>
/// <param name="TypeKey">The type the method reads: its return type, or the type of the object it fills.</param>
internal sealed record RootModel(
    string GroupKey,
    string HintName,
    string? Namespace,
    EquatableArray<ContainingTypeModel> ContainingTypes,
    EquatableArray<string> TopLevelMemberNames,
    string MethodName,
    string Modifiers,
    string ParameterName,
    string? TargetName,
    string TypeKey,
    EquatableArray<ReaderModel> Readers,
    LocationModel Location,
    EquatableArray<DiagnosticModel> Diagnostics)
{
    public bool Fills => TargetName != null;
}

/// <summary>One type declaration around a root method, outermost first.</summary>
internal sealed record ContainingTypeModel(string Keyword, string Name);

/// <summary>How to read one type.</summary>
internal sealed record ReaderModel(
    string TypeKey,
    string ShortName,
    string LongName,
    ReaderKind Kind,
    bool CanUseCreateEmpty,
    EquatableArray<MemberModel> Members,
    bool CallsPostDeserialization,
    EquatableArray<ReaderProblem> Problems);

internal enum ReaderKind
{
    Members,
    CreateFromBlittableJson,
    FillFromBlittableJson
}

/// <param name="Creation">
/// Set when the problem is in creating the object, such as an abstract type or a missing constructor. A method that fills an
/// object gets one the caller created, so it is not affected.
/// </param>
internal sealed record ReaderProblem(ProblemKind Kind, string Message, bool Creation = false);

internal enum ProblemKind
{
    /// <summary>The type or member cannot be read from JSON.</summary>
    Unsupported,

    /// <summary>The generated code cannot reach the type or member from the class that holds the reader.</summary>
    Inaccessible
}

/// <summary>One field or property assignment in a reader.</summary>
/// <param name="DeclaringType">
/// Set when a more derived type declares a member with the same name, which reflection does not count as hiding this one:
/// the member is then set through a cast to this type.
/// </param>
internal sealed record MemberModel(
    string Name,
    MemberReadKind Kind,
    string MemberTypeDisplay,
    string? Helper,
    EquatableArray<string> TypeArguments,
    EquatableArray<ArgumentModel> Arguments,
    string? DeclaringType = null);

internal enum MemberReadKind
{
    /// <summary><c>if (json.TryGet(name, out T value)) result.Member = value;</c></summary>
    TryGet,

    /// <summary><c>if (JsonDeserializationBase.Helper(json, name, out T value)) result.Member = value;</c></summary>
    TryGetHelper,

    /// <summary><c>result.Member = JsonDeserializationBase.Helper(json, name, ...);</c></summary>
    Assign
}

/// <summary>An argument passed to a JsonDeserializationBase helper after the json and the member name.</summary>
internal sealed record ArgumentModel(ArgumentKind Kind, string? Value);

internal enum ArgumentKind
{
    /// <summary>A JsonDeserializationStringDictionaryAttribute instance; Value is the StringComparison member or null.</summary>
    StringDictionaryAttribute,

    /// <summary>The reader of the type in Value, or null.</summary>
    Converter,

    /// <summary>A method group, written as is.</summary>
    Factory
}

internal sealed record DiagnosticModel(string DescriptorId, EquatableArray<string> Arguments, LocationModel Location);

internal sealed record LocationModel(string FilePath, TextSpan Span, LinePositionSpan LineSpan)
{
    public static LocationModel From(Location location)
    {
        FileLinePositionSpan lineSpan = location.GetLineSpan();
        return new LocationModel(lineSpan.Path, location.SourceSpan, lineSpan.Span);
    }

    public Location ToLocation() => Location.Create(FilePath, Span, LineSpan);
}

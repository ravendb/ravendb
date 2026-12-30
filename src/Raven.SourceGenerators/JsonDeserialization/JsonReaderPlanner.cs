using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Microsoft.CodeAnalysis.CSharp.Syntax;
using Raven.SourceGenerators.Shared;

namespace Raven.SourceGenerators.JsonDeserialization;

/// <summary>
/// Turns one [BlittableJsonDeserializer] method into a <see cref="RootModel"/>: the method itself plus a reader for every type
/// reachable from its return type.
/// </summary>
/// <remarks>
/// Members are selected the way reflection lists them (see ReaderPlanner.SelectMembers): the readers replace ones built with
/// reflection at runtime, and FastTests.Blittable.GeneratedJsonDeserializerTests uses reflection to check that every reader
/// sets every member it should.
/// </remarks>
internal static class RootPlanner
{
    public static RootModel Plan(GeneratorAttributeSyntaxContext context, CancellationToken token)
    {
        IMethodSymbol method = (IMethodSymbol)context.TargetSymbol;
        MethodDeclarationSyntax syntax = (MethodDeclarationSyntax)context.TargetNode;
        LocationModel location = LocationModel.From(syntax.Identifier.GetLocation());

        List<INamedTypeSymbol> containingTypes = new();
        for (INamedTypeSymbol? type = method.ContainingType; type != null; type = type.ContainingType)
            containingTypes.Insert(0, type);

        INamedTypeSymbol topLevel = containingTypes[0];
        string groupKey = Symbols.Display(topLevel);
        string hintName = groupKey.Substring("global::".Length) + ".Readers.g.cs";
        string? @namespace = topLevel.ContainingNamespace.IsGlobalNamespace ? null : topLevel.ContainingNamespace.ToDisplayString();

        EquatableArray<ContainingTypeModel> containingTypeModels = EquatableArray.From(containingTypes.Select(t =>
            new ContainingTypeModel(t.TypeKind == TypeKind.Struct ? "struct" : "class", Symbols.Escape(t.Name))));
        EquatableArray<string> topLevelMemberNames = EquatableArray.From(topLevel.MemberNames.OrderBy(n => n, StringComparer.Ordinal));

        string? methodProblem = ValidateMethod(method, syntax);
        if (methodProblem != null)
            return Invalid(BlittableJsonDeserializerDiagnostics.InvalidMethod, method.Name, methodProblem);

        foreach (INamedTypeSymbol type in containingTypes)
        {
            if (IsPartialNonGenericClassOrStruct(type, token) == false)
                return Invalid(BlittableJsonDeserializerDiagnostics.InvalidContainingType, type.ToDisplayString());
        }

        ReaderPlanner planner = new(context.SemanticModel.Compilation, topLevel, token);
        bool fills = method.ReturnsVoid;
        string typeKey = planner.Plan(fills ? method.Parameters[1].Type : method.ReturnType);

        // The method fills an object the caller already created, which CreateFromBlittableJson cannot do: it creates its own.
        if (fills && planner.Readers.First(r => r.TypeKey == typeKey).Kind == ReaderKind.CreateFromBlittableJson)
            return Invalid(BlittableJsonDeserializerDiagnostics.InvalidMethod, method.Name, $"'{method.Parameters[1].Type.ToDisplayString()}' is created by its CreateFromBlittableJson method, so it cannot be filled");

        return new RootModel(
            groupKey,
            hintName,
            @namespace,
            containingTypeModels,
            topLevelMemberNames,
            Symbols.Escape(method.Name),
            Symbols.AccessibilityText(method.DeclaredAccessibility) + (syntax.Modifiers.Any(SyntaxKind.NewKeyword) ? " new" : string.Empty),
            Symbols.Escape(method.Parameters[0].Name),
            fills ? Symbols.Escape(method.Parameters[1].Name) : null,
            typeKey,
            planner.Readers,
            location,
            EquatableArray<DiagnosticModel>.Empty);

        RootModel Invalid(DiagnosticDescriptor descriptor, params string[] arguments)
        {
            DiagnosticModel diagnostic = new(descriptor.Id, new EquatableArray<string>(arguments), location);
            return new RootModel(groupKey, hintName, @namespace, containingTypeModels, topLevelMemberNames, method.Name, "private",
                "json", null, string.Empty, EquatableArray<ReaderModel>.Empty, location, new EquatableArray<DiagnosticModel>(new[] { diagnostic }));
        }
    }

    private static string? ValidateMethod(IMethodSymbol method, MethodDeclarationSyntax syntax)
    {
        if (syntax.Modifiers.Any(SyntaxKind.PartialKeyword) == false)
            return "it is not partial";
        if (method.IsStatic == false)
            return "it is not static";
        if (syntax.Body != null || syntax.ExpressionBody != null)
            return "it has a body";
        if (method.IsGenericMethod)
            return "it is generic";
        if (method.Parameters.Length == 0 || method.Parameters[0].RefKind != RefKind.None || Symbols.IsBlittableObject(method.Parameters[0].Type) == false)
            return "it does not take a BlittableJsonReaderObject first";

        // void Fill(BlittableJsonReaderObject json, T target) sets the members of target.
        if (method.ReturnsVoid)
        {
            if (method.Parameters.Length != 2 || method.Parameters[1].RefKind != RefKind.None)
                return "it returns void and does not take the object to fill as its second parameter";
            if (method.Parameters[1].Type.TypeKind != TypeKind.Class)
                return "the object it fills is not a class";
            return null;
        }

        if (method.ReturnsByRef || method.ReturnsByRefReadonly)
            return "it returns by reference";
        if (method.ReturnType.TypeKind is TypeKind.Error or TypeKind.TypeParameter)
            return "its return type is not a concrete type";
        if (method.Parameters.Length != 1)
            return "it returns a value and takes more than the BlittableJsonReaderObject";
        return null;
    }

    private static bool IsPartialNonGenericClassOrStruct(INamedTypeSymbol type, CancellationToken token)
    {
        if (type.TypeKind is not (TypeKind.Class or TypeKind.Struct) || type.IsRecord || type.Arity != 0)
            return false;

        foreach (SyntaxReference reference in type.DeclaringSyntaxReferences)
        {
            if (reference.GetSyntax(token) is not TypeDeclarationSyntax declaration || declaration.Modifiers.Any(SyntaxKind.PartialKeyword) == false)
                return false;
        }

        return true;
    }
}

/// <summary>Plans the reader of every type reachable from one root, following JsonDeserializationBase.</summary>
/// <remarks>
/// Roslyn does not import private members of referenced assemblies. A private setter of a type from another assembly
/// (a Raven.Client type read by Raven.Server) looks like no setter at all, so its property is skipped without an error,
/// while reflection sees the setter. FastTests.Blittable.GeneratedJsonDeserializerTests gives every member reflection sees a
/// value and checks the reader set it, which is what catches such a member: make its setter internal.
/// </remarks>
internal sealed class ReaderPlanner(Compilation compilation, INamedTypeSymbol within, CancellationToken token)
{
    private readonly Dictionary<string, ReaderModel?> _readers = new(StringComparer.Ordinal);
    private readonly List<string> _order = new();

    public EquatableArray<ReaderModel> Readers => EquatableArray.From(_order.Select(key => _readers[key]!));

    /// <summary>Plans the reader of <paramref name="type"/>, once per type, and returns its key.</summary>
    public string Plan(ITypeSymbol type)
    {
        string key = Symbols.Display(type);
        if (_readers.ContainsKey(key))
            return key;

        token.ThrowIfCancellationRequested();

        // The placeholder lets a type reach itself, as a tree node does, without planning forever.
        _readers[key] = null;
        _order.Add(key);
        _readers[key] = BuildReader(type, key);
        return key;
    }

    // A type is read by its own CreateFromBlittableJson method, by IFillFromBlittableJson, or member by member.
    private ReaderModel BuildReader(ITypeSymbol type, string key)
    {
        List<ReaderProblem> problems = new();
        List<MemberModel> members = new();
        ReaderKind kind = ReaderKind.Members;
        bool callsPostDeserialization = false;

        if (compilation.IsSymbolAccessibleWithin(type, within) == false)
            problems.Add(Inaccessible($"the type '{type.ToDisplayString()}' is not accessible"));

        if (type is not INamedTypeSymbol named || named.TypeKind is TypeKind.Error or TypeKind.Delegate)
        {
            problems.Add(Unsupported("it has no parameterless constructor"));
            return Result();
        }

        if (Symbols.IsBlittableArray(named))
        {
            problems.Add(Unsupported("a BlittableJsonReaderArray cannot be read from an object"));
            return Result();
        }

        if (Symbols.HasAttribute(named, Symbols.CreateFromBlittableJsonAttribute))
        {
            kind = ReaderKind.CreateFromBlittableJson;
            CheckCreateFromBlittableJsonMethod(named, problems);
            return Result();
        }

        if (named.TypeKind == TypeKind.Interface)
        {
            problems.Add(Unsupported("it is an interface"));
            return Result();
        }

        // The members are planned even when the type cannot be created: a method that fills an object of the type only sets them.
        // The emitter reports these problems only where it creates the object.
        if (named.TypeKind == TypeKind.Class)
        {
            IMethodSymbol? constructor = named.InstanceConstructors.FirstOrDefault(c => c.Parameters.Length == 0);
            if (named.IsAbstract)
                problems.Add(CannotCreate(Unsupported("it is abstract")));
            else if (constructor == null)
                problems.Add(CannotCreate(Unsupported(named.DeclaringSyntaxReferences.IsEmpty
                    ? "it has no parameterless constructor that is visible here, a private one in another assembly is not, make it internal"
                    : "it has no parameterless constructor")));
            else if (compilation.IsSymbolAccessibleWithin(constructor, within) == false)
                problems.Add(CannotCreate(Inaccessible($"the parameterless constructor of '{named.ToDisplayString()}' is not accessible, make it internal")));
        }

        if (named.TypeKind == TypeKind.Enum)
            return Result(canUseCreateEmpty: true);

        if (named.AllInterfaces.Any(Symbols.IsFillFromBlittableJson))
        {
            kind = ReaderKind.FillFromBlittableJson;
            if (named.IsValueType)
                problems.Add(Unsupported("a struct cannot implement IFillFromBlittableJson"));
            return Result();
        }

        foreach ((ISymbol member, ITypeSymbol memberType, bool shadowed) in SelectMembers(named, problems))
        {
            MemberModel? model = PlanMember(member, memberType, problems);
            if (model != null)
                members.Add(shadowed ? model with { DeclaringType = Symbols.Display(member.ContainingType) } : model);
        }

        callsPostDeserialization = named.AllInterfaces.Any(Symbols.IsPostJsonDeserialization);
        if (callsPostDeserialization && named.IsValueType)
            problems.Add(Unsupported("a struct cannot implement IPostJsonDeserialization"));

        return Result(canUseCreateEmpty: members.Count == 0 && callsPostDeserialization == false && Symbols.SatisfiesNewConstraint(named));

        ReaderModel Result(bool canUseCreateEmpty = false) => new(
            key,
            Symbols.ShortName(type),
            Symbols.LongName(type),
            kind,
            canUseCreateEmpty && problems.Count == 0,
            EquatableArray.From(members),
            callsPostDeserialization,
            EquatableArray.From(problems));
    }

    private void CheckCreateFromBlittableJsonMethod(INamedTypeSymbol type, List<ReaderProblem> problems)
    {
        IMethodSymbol? method = FindCreateFromBlittableJsonMethod(type, problems);
        if (method != null && compilation.IsSymbolAccessibleWithin(method, within) == false)
            problems.Add(Inaccessible($"'{type.ToDisplayString()}.CreateFromBlittableJson' is not accessible, make it internal"));
    }

    private IMethodSymbol? FindCreateFromBlittableJsonMethod(INamedTypeSymbol type, List<ReaderProblem> problems)
    {
        // type.GetMethod("CreateFromBlittableJson", BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static)
        IMethodSymbol[] methods = type.GetMembers("CreateFromBlittableJson").OfType<IMethodSymbol>().Where(m => m.IsStatic).ToArray();
        if (methods.Length != 1)
        {
            problems.Add(Unsupported(methods.Length == 0
                ? "it has [CreateFromBlittableJson] but no static CreateFromBlittableJson method"
                : "it has more than one static CreateFromBlittableJson method"));
            return null;
        }

        IMethodSymbol method = methods[0];
        if (method.Parameters.Length != 1 || Symbols.IsBlittableObject(method.Parameters[0].Type) == false ||
            compilation.ClassifyCommonConversion(method.ReturnType, type) is not { IsIdentity: true } and not { IsReference: true, IsImplicit: true })
        {
            problems.Add(Unsupported($"'{type.ToDisplayString()}.CreateFromBlittableJson' must take a BlittableJsonReaderObject and return '{type.ToDisplayString()}'"));
            return null;
        }

        return method;
    }

    // typeof(T).GetFields(Public | NonPublic | Instance) then typeof(T).GetProperties(Static | Public | NonPublic | Instance),
    // keeping public fields and fields marked [ForceJsonSerialization], and properties with a setter whose getter is public or
    // that are marked [ForceJsonSerialization], none of them marked [JsonDeserializationIgnore]. Reflection returns the type's
    // own members first, then its bases', leaving out private members of bases and members a more derived type hides by name
    // and signature.
    private List<(ISymbol Member, ITypeSymbol Type, bool Shadowed)> SelectMembers(INamedTypeSymbol type, List<ReaderProblem> problems)
    {
        List<INamedTypeSymbol> levels = new();
        for (INamedTypeSymbol? level = type; level != null; level = level.BaseType)
            levels.Add(level);

        List<(ISymbol, ITypeSymbol, bool)> fields = new();
        List<(ISymbol, ITypeSymbol, bool)> properties = new();

        for (int depth = 0; depth < levels.Count; depth++)
        {
            bool inherited = depth > 0;
            foreach (ISymbol member in levels[depth].GetMembers())
            {
                if (member.IsImplicitlyDeclared)
                    continue;

                if (member is IFieldSymbol field)
                {
                    if (field.IsStatic || field.CanBeReferencedByName == false || (inherited && field.DeclaredAccessibility == Accessibility.Private))
                        continue;

                    bool isPublic = field.DeclaredAccessibility == Accessibility.Public;
                    if (isPublic == false && Symbols.HasAttribute(field, Symbols.ForceJsonSerializationAttribute) == false)
                        continue;

                    if (Symbols.HasAttribute(field, Symbols.JsonDeserializationIgnoreAttribute))
                        continue;

                    MemberVisibility fieldVisibility = Visibility(levels, depth, field);
                    if (fieldVisibility == MemberVisibility.Hidden)
                        continue;

                    if (field.IsReadOnly)
                    {
                        problems.Add(Unsupported($"'{Symbols.Readable(field)}' is a readonly field"));
                        continue;
                    }

                    if (compilation.IsSymbolAccessibleWithin(field, within) == false)
                    {
                        problems.Add(Inaccessible($"the field '{Symbols.Readable(field)}' is not accessible, make it internal"));
                        continue;
                    }

                    fields.Add((field, field.Type, fieldVisibility == MemberVisibility.Shadowed));
                }
                else if (member is IPropertySymbol property)
                {
                    if (inherited && (property.IsStatic || property.DeclaredAccessibility == Accessibility.Private))
                        continue;

                    if (property.GetMethod != null && property.GetMethod.DeclaredAccessibility != Accessibility.Public &&
                        Symbols.HasPropertyAttribute(property, Symbols.ForceJsonSerializationAttribute) == false)
                        continue;

                    if (property.SetMethod == null || Symbols.HasPropertyAttribute(property, Symbols.JsonDeserializationIgnoreAttribute))
                        continue;

                    MemberVisibility propertyVisibility = Visibility(levels, depth, property);
                    if (propertyVisibility == MemberVisibility.Hidden)
                        continue;

                    if (property.IsStatic)
                    {
                        problems.Add(Unsupported($"'{Symbols.Readable(property)}' is a settable static property"));
                        continue;
                    }

                    if (property.IsIndexer)
                    {
                        problems.Add(Unsupported("it has a settable indexer"));
                        continue;
                    }

                    if (property.CanBeReferencedByName == false)
                    {
                        problems.Add(Inaccessible($"the property '{Symbols.Readable(property)}' cannot be set by name"));
                        continue;
                    }

                    if (property.SetMethod.IsInitOnly)
                    {
                        problems.Add(Inaccessible($"the property '{Symbols.Readable(property)}' has an init-only setter, make it a regular setter"));
                        continue;
                    }

                    if (compilation.IsSymbolAccessibleWithin(property, within) == false ||
                        compilation.IsSymbolAccessibleWithin(property.SetMethod, within) == false)
                    {
                        problems.Add(Inaccessible($"the setter of '{Symbols.Readable(property)}' is not accessible, make it internal"));
                        continue;
                    }

                    properties.Add((property, property.Type, propertyVisibility == MemberVisibility.Shadowed));
                }
            }
        }

        fields.AddRange(properties);
        return fields;
    }

    private enum MemberVisibility
    {
        Visible,

        /// <summary>Reflection leaves the member out, so it is not read.</summary>
        Hidden,

        /// <summary>Reflection returns the member, but a derived member with the same name hides it from C# by name.</summary>
        Shadowed
    }

    // Reflection hides a field or property of a base type when a more derived type declares one of the same kind, name and
    // signature, or overrides it. The signature is the declared one, before type arguments are substituted:
    // TimeSeriesRangeResult<TValues>.Entries (TValues[]) does not hide TimeSeriesRangeResult.Entries (TimeSeriesEntry[]),
    // even in TimeSeriesRangeResult<TimeSeriesEntry>, so both are read.
    private static MemberVisibility Visibility(List<INamedTypeSymbol> levels, int depth, ISymbol member)
    {
        bool shadowed = false;
        for (int i = 0; i < depth; i++)
        {
            foreach (ISymbol derived in levels[i].GetMembers(member.Name))
            {
                shadowed = true;

                if (derived.IsStatic || derived.Kind != member.Kind)
                    continue;

                if (derived is IPropertySymbol derivedProperty && member is IPropertySymbol property && Symbols.Overrides(derivedProperty, property))
                    return MemberVisibility.Hidden;

                if (SymbolEqualityComparer.Default.Equals(DeclaredType(derived), DeclaredType(member)))
                    return MemberVisibility.Hidden;
            }
        }

        return shadowed ? MemberVisibility.Shadowed : MemberVisibility.Visible;

        static ITypeSymbol DeclaredType(ISymbol symbol) =>
            symbol is IFieldSymbol field ? field.OriginalDefinition.Type : ((IPropertySymbol)symbol).OriginalDefinition.Type;
    }

    // How a member of this type is read: the first rule that fits picks the JsonDeserializationBase helper.
    private MemberModel? PlanMember(ISymbol member, ITypeSymbol propertyType, List<ReaderProblem> problems)
    {
        string name = Symbols.Escape(member.Name);
        string propertyDisplay = Symbols.Display(propertyType);
        ITypeSymbol type = Symbols.UnwrapNullable(propertyType);

        ArgumentModel DictionaryAttribute() => new(ArgumentKind.StringDictionaryAttribute, Symbols.StringDictionaryComparison(member));

        ArgumentModel Converter(ITypeSymbol converterType) => new(ArgumentKind.Converter, Plan(converterType));

        if (Symbols.IsScalar(type))
            return TryGet(generic: type.SpecialType is not (SpecialType.System_String or SpecialType.System_Double));

        if (Symbols.IsNamed(type, "System", "TimeSpan"))
            return TryGetHelper(SymbolEqualityComparer.Default.Equals(type, propertyType) ? "TryGetTimeSpan" : "TryGetNullableTimeSpan");

        if (Symbols.IsNamed(type, "Sparrow", "Size"))
            return TryGetHelper(SymbolEqualityComparer.Default.Equals(type, propertyType) ? "TryGetSize" : "TryGetNullableSize");

        if (propertyType is INamedTypeSymbol { IsGenericType: true } generic)
        {
            ITypeSymbol[] arguments = generic.TypeArguments.ToArray();
            if (Symbols.IsGeneric(generic, "Dictionary`2") || Symbols.IsGeneric(generic, "IDictionary`2"))
            {
                ITypeSymbol keyType = arguments[0];
                ITypeSymbol valueType = arguments[1];
                string keyDisplay = Symbols.Display(keyType);
                string valueDisplay = Symbols.Display(valueType);

                if (valueType.SpecialType == SpecialType.System_String)
                {
                    if (keyType.SpecialType == SpecialType.System_String)
                        return Assign("ToDictionaryOfString", Array.Empty<string>(), DictionaryAttribute());
                    if (keyType.TypeKind == TypeKind.Enum)
                        return Assign("ToDictionaryOfEnumKeys", new[] { keyDisplay });
                    if (Symbols.IsPrimitive(keyType))
                        return Assign("ToDictionaryOfPrimitiveKeys", new[] { keyDisplay });

                    problems.Add(Unsupported($"'{member.Name}' is a dictionary of strings with keys of type '{keyDisplay}'"));
                    return null;
                }

                string? stringKeyedHelper = StringKeyedDictionaryHelper(valueType);
                if (stringKeyedHelper != null && keyType.SpecialType != SpecialType.System_String)
                {
                    problems.Add(Unsupported($"'{member.Name}' is a dictionary with keys of type '{keyDisplay}', {stringKeyedHelper} reads only string keys"));
                    return null;
                }

                if (Symbols.IsDictionaryOfStringTo(valueType, SpecialType.System_String))
                    return Assign("ToDictionaryOfDictionaryOfStringArray", Array.Empty<string>(), DictionaryAttribute());
                if (Symbols.IsDictionaryOfStringTo(valueType, SpecialType.System_Double))
                    return Assign("ToDictionaryOfDictionaryOfDoubleArray", Array.Empty<string>(), DictionaryAttribute());
                if (Symbols.IsArrayOf(valueType, SpecialType.System_String))
                    return Assign("ToDictionaryOfStringArray", Array.Empty<string>(), DictionaryAttribute());
                if (Symbols.IsArrayOf(valueType, SpecialType.System_Double))
                    return Assign("ToDictionaryOfDoubleArray", Array.Empty<string>(), DictionaryAttribute());
                if (Symbols.IsListOf(valueType, SpecialType.System_String))
                    return Assign("ToDictionaryOfStringList", Array.Empty<string>(), DictionaryAttribute());

                if (valueType is INamedTypeSymbol valueList && Symbols.IsGeneric(valueList, "List`1"))
                {
                    ITypeSymbol listType = valueList.TypeArguments[0];
                    return Assign("ToDictionaryOfList", new[] { keyDisplay, Symbols.Display(listType) }, DictionaryAttribute(), Converter(listType));
                }

                if (valueType.TypeKind == TypeKind.Enum)
                    return Assign("ToDictionaryOfEnum", new[] { valueDisplay }, DictionaryAttribute());

                if (valueType.SpecialType is SpecialType.System_Int64 or SpecialType.System_Double)
                    return Assign("ToDictionaryOfPrimitive", new[] { valueDisplay }, DictionaryAttribute());

                // ToDictionary throws for Dictionary<,> values.
                if (valueType is INamedTypeSymbol valueDictionary && Symbols.IsGeneric(valueDictionary, "Dictionary`2"))
                {
                    problems.Add(Unsupported($"'{member.Name}' is a dictionary of dictionaries, which JsonDeserializationBase.ToDictionary cannot read"));
                    return null;
                }

                // ToDictionary does not call the converter for BlittableJsonReaderObject values, so none is passed.
                ArgumentModel converter = Symbols.IsBlittableObject(valueType)
                    ? new ArgumentModel(ArgumentKind.Converter, null)
                    : Converter(valueType);
                return Assign("ToDictionary", new[] { keyDisplay, valueDisplay }, DictionaryAttribute(), converter);
            }

            if (Symbols.IsGeneric(generic, "List`1") && Symbols.IsArrayOf(arguments[0], SpecialType.System_String))
                return Assign("ToListOfStringArray", Array.Empty<string>());

            bool isReadOnlyListOfStrings = Symbols.IsGeneric(generic, "IReadOnlyList`1") && arguments[0].SpecialType == SpecialType.System_String;
            if (isReadOnlyListOfStrings || Symbols.IsListOf(generic, SpecialType.System_String) ||
                (Symbols.IsGeneric(generic, "HashSet`1") && arguments[0].SpecialType == SpecialType.System_String))
            {
                string collection = isReadOnlyListOfStrings ? "global::System.Collections.Generic.List<string>" : propertyDisplay;
                return Assign("ToCollectionOfString", new[] { collection });
            }

            if (Symbols.IsGeneric(generic, "List`1") || Symbols.IsGeneric(generic, "IReadOnlyList`1"))
                return Assign("ToList", new[] { Symbols.Display(arguments[0]) }, Converter(arguments[0]));

            if (Symbols.IsGeneric(generic, "HashSet`1"))
                return Assign("ToHashSet", new[] { Symbols.Display(arguments[0]) }, Converter(arguments[0]));
        }

        if (Symbols.IsArrayOf(propertyType, SpecialType.System_String))
            return Assign("ToArrayOfString", Array.Empty<string>());

        if (Symbols.IsArrayOf(propertyType, SpecialType.System_Double))
            return Assign("ToArrayOfDouble", Array.Empty<string>());

        if (propertyType is IArrayTypeSymbol array)
        {
            if (array.IsSZArray == false)
            {
                problems.Add(Unsupported($"'{member.Name}' is a multidimensional array"));
                return null;
            }

            return Assign("ToArray", new[] { Symbols.Display(array.ElementType) }, Converter(array.ElementType));
        }

        if (propertyType.SpecialType == SpecialType.System_Object || Symbols.IsPrimitive(propertyType))
            return Assign("GetPrimitiveProperty", new[] { propertyDisplay });

        if (propertyType is INamedTypeSymbol namedProperty && Symbols.HasAttribute(namedProperty, Symbols.CreateFromBlittableJsonAttribute))
        {
            IMethodSymbol? method = FindCreateFromBlittableJsonMethod(namedProperty, problems);
            if (method == null)
                return null;

            if (compilation.IsSymbolAccessibleWithin(method, within) == false)
            {
                problems.Add(Inaccessible($"'{propertyDisplay}.CreateFromBlittableJson' is not accessible, make it internal"));
                return null;
            }

            return Assign("CreateFromBlittableJsonOrDefault", new[] { propertyDisplay },
                new ArgumentModel(ArgumentKind.Factory, propertyDisplay + ".CreateFromBlittableJson"));
        }

        // ToObject<T> is declared with 'where T : new()', so MakeGenericMethod fails for anything else.
        if (Symbols.SatisfiesNewConstraint(propertyType) == false)
        {
            problems.Add(Unsupported($"'{member.Name}' of type '{propertyDisplay}' has no public parameterless constructor"));
            return null;
        }

        return Assign("ToObject", new[] { propertyDisplay }, Converter(propertyType));

        MemberModel Assign(string helper, string[] typeArguments, params ArgumentModel[] arguments) => new(name, MemberReadKind.Assign, propertyDisplay, helper,
            new EquatableArray<string>(typeArguments), new EquatableArray<ArgumentModel>(arguments));

        MemberModel TryGetHelper(string helper) => new(name, MemberReadKind.TryGetHelper, propertyDisplay, helper,
            EquatableArray<string>.Empty, EquatableArray<ArgumentModel>.Empty);

        MemberModel TryGet(bool generic) => new(name, MemberReadKind.TryGet, propertyDisplay, null,
            generic ? new EquatableArray<string>([propertyDisplay]) : EquatableArray<string>.Empty, EquatableArray<ArgumentModel>.Empty);
    }

    // The dictionary values read by helpers returning Dictionary<string, ...>.
    private static string? StringKeyedDictionaryHelper(ITypeSymbol valueType)
    {
        if (Symbols.IsDictionaryOfStringTo(valueType, SpecialType.System_String))
            return "ToDictionaryOfDictionaryOfStringArray";
        if (Symbols.IsDictionaryOfStringTo(valueType, SpecialType.System_Double))
            return "ToDictionaryOfDictionaryOfDoubleArray";
        if (Symbols.IsArrayOf(valueType, SpecialType.System_String))
            return "ToDictionaryOfStringArray";
        if (Symbols.IsArrayOf(valueType, SpecialType.System_Double))
            return "ToDictionaryOfDoubleArray";
        if (Symbols.IsListOf(valueType, SpecialType.System_String))
            return "ToDictionaryOfStringList";
        if (valueType is INamedTypeSymbol list && Symbols.IsGeneric(list, "List`1"))
            return null;
        if (valueType.TypeKind == TypeKind.Enum)
            return "ToDictionaryOfEnum";
        if (valueType.SpecialType is SpecialType.System_Int64 or SpecialType.System_Double)
            return "ToDictionaryOfPrimitive";
        return null;
    }

    private static ReaderProblem Unsupported(string message) => new(ProblemKind.Unsupported, message);

    private static ReaderProblem Inaccessible(string message) => new(ProblemKind.Inaccessible, message);

    private static ReaderProblem CannotCreate(ReaderProblem problem) => problem with { Creation = true };
}

internal static class Symbols
{
    public const string ForceJsonSerializationAttribute = "ForceJsonSerializationAttribute";
    public const string JsonDeserializationIgnoreAttribute = "JsonDeserializationIgnoreAttribute";
    public const string CreateFromBlittableJsonAttribute = "CreateFromBlittableJsonAttribute";
    private const string StringDictionaryAttribute = "JsonDeserializationStringDictionaryAttribute";
    private const string SparrowJson = "Sparrow.Json";

    public static string Display(ITypeSymbol type) => type.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat);

    /// <summary>The member with the type that declares it, e.g. Raven.Client.Http.ServerNode.ServerVersion.</summary>
    public static string Readable(ISymbol member) => member.ContainingType.ToDisplayString() + "." + member.Name;

    public static string Escape(string identifier) =>
        SyntaxFacts.GetKeywordKind(identifier) != SyntaxKind.None ? "@" + identifier : identifier;

    public static bool IsNamed(ITypeSymbol type, string @namespace, string metadataName) =>
        type is INamedTypeSymbol { ContainingType: null } named &&
        named.MetadataName == metadataName &&
        named.ContainingNamespace.ToDisplayString() == @namespace;

    public static bool IsGeneric(INamedTypeSymbol type, string metadataName) =>
        type.IsGenericType && IsNamed(type.OriginalDefinition, "System.Collections.Generic", metadataName);

    public static bool IsBlittableObject(ITypeSymbol type) => IsNamed(type, SparrowJson, "BlittableJsonReaderObject");

    public static bool IsBlittableArray(ITypeSymbol type) => IsNamed(type, SparrowJson, "BlittableJsonReaderArray");

    public static bool IsFillFromBlittableJson(INamedTypeSymbol type) => IsNamed(type, SparrowJson, "IFillFromBlittableJson");

    public static bool IsPostJsonDeserialization(INamedTypeSymbol type) => IsNamed(type, SparrowJson, "IPostJsonDeserialization");

    public static ITypeSymbol UnwrapNullable(ITypeSymbol type) =>
        type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } nullable ? nullable.TypeArguments[0] : type;

    // The types read with BlittableJsonReaderObject.TryGet.
    public static bool IsScalar(ITypeSymbol type)
    {
        switch (type.SpecialType)
        {
            case SpecialType.System_String:
            case SpecialType.System_Char:
            case SpecialType.System_Boolean:
            case SpecialType.System_Int64:
            case SpecialType.System_UInt64:
            case SpecialType.System_Int32:
            case SpecialType.System_UInt32:
            case SpecialType.System_Single:
            case SpecialType.System_Double:
            case SpecialType.System_Decimal:
            case SpecialType.System_DateTime:
                return true;
        }

        return type.TypeKind == TypeKind.Enum ||
               IsNamed(type, "System", "Guid") ||
               IsNamed(type, "System", "DateTimeOffset") ||
               IsBlittableArray(type) ||
               IsBlittableObject(type);
    }

    // Type.IsPrimitive
    public static bool IsPrimitive(ITypeSymbol type)
    {
        switch (type.SpecialType)
        {
            case SpecialType.System_Boolean:
            case SpecialType.System_Char:
            case SpecialType.System_SByte:
            case SpecialType.System_Byte:
            case SpecialType.System_Int16:
            case SpecialType.System_UInt16:
            case SpecialType.System_Int32:
            case SpecialType.System_UInt32:
            case SpecialType.System_Int64:
            case SpecialType.System_UInt64:
            case SpecialType.System_IntPtr:
            case SpecialType.System_UIntPtr:
            case SpecialType.System_Single:
            case SpecialType.System_Double:
                return true;
            default:
                return false;
        }
    }

    public static bool IsArrayOf(ITypeSymbol type, SpecialType element) =>
        type is IArrayTypeSymbol { IsSZArray: true } array && array.ElementType.SpecialType == element;

    public static bool IsListOf(ITypeSymbol type, SpecialType element) =>
        type is INamedTypeSymbol named && IsGeneric(named, "List`1") && named.TypeArguments[0].SpecialType == element;

    // Dictionary<string, element[]>
    public static bool IsDictionaryOfStringTo(ITypeSymbol type, SpecialType element) =>
        type is INamedTypeSymbol named && IsGeneric(named, "Dictionary`2") &&
        named.TypeArguments[0].SpecialType == SpecialType.System_String &&
        IsArrayOf(named.TypeArguments[1], element);

    // The 'new()' constraint: a struct, or a non-abstract class with a public parameterless constructor.
    public static bool SatisfiesNewConstraint(ITypeSymbol type)
    {
        if (type is not INamedTypeSymbol named)
            return false;
        if (named.IsValueType)
            return true;
        return named.TypeKind == TypeKind.Class && named.IsAbstract == false &&
               named.InstanceConstructors.Any(c => c.Parameters.Length == 0 && c.DeclaredAccessibility == Accessibility.Public);
    }

    public static bool HasAttribute(ISymbol symbol, string sparrowJsonAttribute) =>
        symbol.GetAttributes().Any(a => a.AttributeClass != null && IsNamed(a.AttributeClass, SparrowJson, sparrowJsonAttribute));

    // MemberInfo.IsDefined(Type) looks at overridden properties too.
    public static bool HasPropertyAttribute(IPropertySymbol property, string sparrowJsonAttribute)
    {
        for (IPropertySymbol? current = property; current != null; current = current.OverriddenProperty)
        {
            if (HasAttribute(current, sparrowJsonAttribute))
                return true;
        }

        return false;
    }

    public static bool Overrides(IPropertySymbol derived, IPropertySymbol @base)
    {
        for (IPropertySymbol? current = derived.OverriddenProperty; current != null; current = current.OverriddenProperty)
        {
            if (SymbolEqualityComparer.Default.Equals(current.OriginalDefinition, @base.OriginalDefinition))
                return true;
        }

        return false;
    }

    /// <summary>The StringComparison member named by [JsonDeserializationStringDictionary], or null when there is none.</summary>
    public static string? StringDictionaryComparison(ISymbol member)
    {
        IEnumerable<AttributeData> attributes = member is IPropertySymbol property
            ? Chain(property).SelectMany(p => p.GetAttributes())
            : member.GetAttributes();

        foreach (AttributeData attribute in attributes)
        {
            if (attribute.AttributeClass == null || IsNamed(attribute.AttributeClass, SparrowJson, StringDictionaryAttribute) == false)
                continue;

            TypedConstant argument = attribute.ConstructorArguments[0];
            IFieldSymbol? field = argument.Type?.GetMembers().OfType<IFieldSymbol>()
                .FirstOrDefault(f => f.HasConstantValue && Equals(f.ConstantValue, argument.Value));
            return field?.Name ?? throw new InvalidOperationException($"Unknown StringComparison value '{argument.Value}' on '{member.Name}'");
        }

        return null;

        static IEnumerable<IPropertySymbol> Chain(IPropertySymbol property)
        {
            for (IPropertySymbol? current = property; current != null; current = current.OverriddenProperty)
                yield return current;
        }
    }

    public static string AccessibilityText(Accessibility accessibility) => accessibility switch
    {
        Accessibility.Public => "public",
        Accessibility.Internal => "internal",
        Accessibility.Protected => "protected",
        Accessibility.ProtectedOrInternal => "protected internal",
        Accessibility.ProtectedAndInternal => "private protected",
        _ => "private"
    };

    /// <summary>A readable name for the type, e.g. GetConflictsResult_Conflict.</summary>
    public static string ShortName(ITypeSymbol type) => type switch
    {
        IArrayTypeSymbol array => ShortName(array.ElementType) + "Array",
        INamedTypeSymbol named => (named.ContainingType != null ? ShortName(named.ContainingType) + "_" : string.Empty) +
                                  named.Name + string.Concat(named.TypeArguments.Select(a => "_" + ShortName(a))),
        _ => type.Name
    };

    /// <summary>The short name prefixed by the namespace, used when short names collide.</summary>
    public static string LongName(ITypeSymbol type)
    {
        ITypeSymbol root = type;
        while (root is IArrayTypeSymbol array)
            root = array.ElementType;

        string @namespace = root.ContainingNamespace == null || root.ContainingNamespace.IsGlobalNamespace
            ? string.Empty
            : root.ContainingNamespace.ToDisplayString().Replace('.', '_') + "_";

        return @namespace + ShortName(type);
    }
}

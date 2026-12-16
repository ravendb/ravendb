using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Linq;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Raven.SourceGenerators.JsonDeserialization;

/// <summary>
/// Writes one {TopLevelType}.Readers.g.cs per type that holds [JsonDeserializer] methods: the bodies of those methods and
/// a private reader for every other type they need.
/// </summary>
internal static class JsonReaderEmitter
{
    // Every generated file declares 'using BJRO = global::Sparrow.Json.BlittableJsonReaderObject;' and writes BJRO in its place.
    // Anything else named BJRO that a [JsonDeserializer] method can see hides the alias, and the generated file then fails to compile.
    private const string Blittable = "global::Sparrow.Json.BlittableJsonReaderObject";
    private const string BlittableAlias = "BJRO";
    private static readonly Regex BlittableInTypeName = new(@"global::Sparrow\.Json\.BlittableJsonReaderObject(?!\w)");
    private const string Helpers = "global::Sparrow.Json.JsonDeserializationBase";
    private const string StringDictionaryAttribute = "global::Sparrow.Json.JsonDeserializationStringDictionaryAttribute";

    public static void Emit(SourceProductionContext context, ImmutableArray<RootModel> roots)
    {
        foreach (IGrouping<string, RootModel> group in roots.GroupBy(r => r.GroupKey).OrderBy(g => g.Key, StringComparer.Ordinal))
        {
            context.CancellationToken.ThrowIfCancellationRequested();

            List<RootModel> ordered = group
                .OrderBy(r => r.Location.FilePath, StringComparer.Ordinal)
                .ThenBy(r => r.Location.Span.Start)
                .ToList();

            new GroupEmitter(context, ordered).Emit();
        }
    }

    private sealed class GroupEmitter(SourceProductionContext context, List<RootModel> roots)
    {
        private readonly Dictionary<string, ReaderModel> _readers = new(StringComparer.Ordinal);
        private readonly Dictionary<string, RootModel> _firstRootReaching = new(StringComparer.Ordinal);
        private readonly Dictionary<string, RootModel> _owners = new(StringComparer.Ordinal);
        private readonly List<string> _withBody = new();
        private readonly Dictionary<string, string> _methodNames = new(StringComparer.Ordinal);
        private readonly SortedDictionary<string, string> _stringDictionaryFields = new(StringComparer.Ordinal);
        private readonly HashSet<string> _takenNames = new(StringComparer.Ordinal);
        private readonly StringBuilder _builder = new();
        private int _indent;

        public void Emit()
        {
            List<RootModel> valid = new();
            foreach (RootModel root in roots)
            {
                foreach (DiagnosticModel diagnostic in root.Diagnostics)
                    context.ReportDiagnostic(Diagnostic.Create(JsonDeserializerDiagnostics.Get(diagnostic.DescriptorId), diagnostic.Location.ToLocation(), diagnostic.Arguments.ToArray<object>()));

                if (root.Diagnostics.Count == 0)
                    valid.Add(root);
            }

            if (valid.Count == 0)
                return;

            foreach (string name in valid[0].TopLevelMemberNames)
                _takenNames.Add(name);

            foreach (RootModel root in valid)
            {
                foreach (ReaderModel reader in root.Readers)
                {
                    if (_readers.ContainsKey(reader.TypeKey))
                        continue;

                    _readers[reader.TypeKey] = reader;
                    _firstRootReaching[reader.TypeKey] = root;
                }

                // The first method declared directly in the top-level type holds the reader of its type, the others call it.
                if (root.ContainingTypes.Count == 1 && _owners.ContainsKey(root.ReturnTypeKey) == false)
                    _owners[root.ReturnTypeKey] = root;
            }

            FindReadersWithBody(valid);
            NameReaders();
            ReportProblems();
            Write(valid);

            context.AddSource(valid[0].HintName, _builder.ToString());
        }

        // Every root's type gets a method body, and so does every converter that CreateEmpty<T> cannot stand in for.
        private void FindReadersWithBody(List<RootModel> roots)
        {
            HashSet<string> seen = new(StringComparer.Ordinal);
            Queue<string> pending = new();

            foreach (RootModel root in roots)
                Require(root.ReturnTypeKey);

            while (pending.Count > 0)
            {
                ReaderModel reader = _readers[pending.Dequeue()];
                if (reader.Problems.Count > 0)
                    continue;

                foreach (MemberModel member in reader.Members)
                {
                    foreach (ArgumentModel argument in member.Arguments)
                    {
                        if (argument.Value == null)
                            continue;

                        if (argument.Kind == ArgumentKind.StringDictionaryAttribute)
                            _stringDictionaryFields[argument.Value] = string.Empty;
                        else if (argument.Kind == ArgumentKind.Converter && (_readers[argument.Value].CanUseCreateEmpty == false || _owners.ContainsKey(argument.Value)))
                            Require(argument.Value);
                    }
                }
            }

            return;

            void Require(string typeKey)
            {
                if (seen.Add(typeKey) == false)
                    return;

                _withBody.Add(typeKey);
                pending.Enqueue(typeKey);
            }
        }

        private void NameReaders()
        {
            foreach (KeyValuePair<string, RootModel> owner in _owners)
                _methodNames[owner.Key] = owner.Value.MethodName;

            List<string> privateReaders = _withBody.Where(key => _owners.ContainsKey(key) == false).ToList();
            Dictionary<string, int> shortNameCounts = privateReaders
                .GroupBy(key => _readers[key].ShortName, StringComparer.Ordinal)
                .ToDictionary(g => g.Key, g => g.Count(), StringComparer.Ordinal);

            foreach (string key in privateReaders.OrderBy(key => key, StringComparer.Ordinal))
            {
                ReaderModel reader = _readers[key];
                string name = "Read_" + reader.ShortName;
                if (shortNameCounts[reader.ShortName] > 1 || _takenNames.Contains(name))
                    name = "Read_" + reader.LongName;

                _methodNames[key] = Unique(name);
            }

            foreach (string comparison in _stringDictionaryFields.Keys.ToList())
                _stringDictionaryFields[comparison] = Unique("StringDictionary" + comparison);
        }

        private string Unique(string name)
        {
            string candidate = name;
            for (int i = 2; _takenNames.Add(candidate) == false; i++)
                candidate = name + i;
            return candidate;
        }

        private void ReportProblems()
        {
            foreach (string key in _withBody)
            {
                foreach (ReaderProblem problem in _readers[key].Problems)
                {
                    DiagnosticDescriptor descriptor = problem.Kind == ProblemKind.Inaccessible
                        ? JsonDeserializerDiagnostics.InaccessibleMember
                        : JsonDeserializerDiagnostics.UnsupportedType;

                    context.ReportDiagnostic(Diagnostic.Create(descriptor, _firstRootReaching[key].Location.ToLocation(), Readable(key), problem.Message));
                }
            }
        }

        private void Write(List<RootModel> roots)
        {
            RootModel first = roots[0];

            Line("// <auto-generated/>");
            Line("#nullable disable");
            Line("#pragma warning disable CS0612, CS0618 // members are read whether or not they are obsolete, like the routines built at runtime do");
            Line();

            Line($"using {BlittableAlias} = {Blittable};");
            Line();

            if (first.Namespace != null)
            {
                Line("namespace " + first.Namespace);
                Open();
            }

            ContainingTypeModel topLevel = first.ContainingTypes[0];
            Line($"partial {topLevel.Keyword} {topLevel.Name}");
            Open();

            bool separate = false;
            void Separate()
            {
                if (separate)
                    Line();
                separate = true;
            }

            foreach (KeyValuePair<string, string> field in _stringDictionaryFields)
            {
                Line($"private static readonly {StringDictionaryAttribute} {field.Value} = new {StringDictionaryAttribute}(global::System.StringComparison.{field.Key});");
                separate = true;
            }

            foreach (RootModel root in roots.Where(r => r.ContainingTypes.Count == 1))
            {
                Separate();
                string header = $"{root.Modifiers} static partial {Type(root.ReturnTypeKey)} {root.MethodName}({BlittableAlias} {root.ParameterName})";
                if (ReferenceEquals(_owners[root.ReturnTypeKey], root))
                {
                    Line(header);
                    WriteBody(root.ReturnTypeKey, root.ParameterName);
                }
                else
                {
                    Line($"{header} => {_methodNames[root.ReturnTypeKey]}({root.ParameterName});");
                }
            }

            foreach (string key in _withBody.Where(key => _owners.ContainsKey(key) == false))
            {
                Separate();
                Line($"private static {Type(key)} {_methodNames[key]}({BlittableAlias} json)");
                WriteBody(key, "json");
            }

            WriteNestedTypes(roots, depth: 1, ref separate);

            Close();
            if (first.Namespace != null)
                Close();
        }

        private void WriteNestedTypes(List<RootModel> roots, int depth, ref bool separate)
        {
            List<RootModel> nested = roots.Where(r => r.ContainingTypes.Count > depth).ToList();
            foreach (string name in nested.Select(r => r.ContainingTypes[depth].Name).Distinct(StringComparer.Ordinal).ToList())
            {
                List<RootModel> inType = nested.Where(r => r.ContainingTypes[depth].Name == name).ToList();
                ContainingTypeModel type = inType[0].ContainingTypes[depth];

                if (separate)
                    Line();
                separate = true;

                Line($"partial {type.Keyword} {type.Name}");
                Open();

                bool separateInner = false;
                foreach (RootModel root in inType.Where(r => r.ContainingTypes.Count == depth + 1))
                {
                    if (separateInner)
                        Line();
                    separateInner = true;

                    Line($"{root.Modifiers} static partial {Type(root.ReturnTypeKey)} {root.MethodName}({BlittableAlias} {root.ParameterName}) => " +
                         $"{root.GroupKey}.{_methodNames[root.ReturnTypeKey]}({root.ParameterName});");
                }

                WriteNestedTypes(inType, depth + 1, ref separateInner);

                Close();
            }
        }

        private void WriteBody(string typeKey, string parameter)
        {
            ReaderModel reader = _readers[typeKey];
            Open();

            if (reader.Problems.Count > 0)
            {
                // The build already fails with the diagnostics reported for these problems.
                string message = $"Could not build json parser for {Readable(typeKey)}: {string.Join("; ", reader.Problems.Select(p => p.Message))}";
                Line($"throw new global::System.NotSupportedException({SymbolDisplay.FormatLiteral(message, quote: true)});");
                Close();
                return;
            }

            string result = parameter == "result" ? "instance" : "result";
            string type = Type(typeKey);

            switch (reader.Kind)
            {
                case ReaderKind.CreateFromBlittableJson:
                    Line($"return {type}.CreateFromBlittableJson({parameter});");
                    Close();
                    return;

                case ReaderKind.FillFromBlittableJson:
                    Line($"{type} {result} = new {type}();");
                    Line($"((global::Sparrow.Json.IFillFromBlittableJson){result}).FillFromBlittableJson({parameter});");
                    Line($"return {result};");
                    Close();
                    return;
            }

            HashSet<string> locals = new(StringComparer.Ordinal) { parameter, result, "nameof" };
            Line($"{type} {result} = new {type}();");

            foreach (MemberModel member in reader.Members)
            {
                // A base member that a derived member of the same name shadows is reached through a cast to its own type.
                string owner = member.DeclaringType == null ? type : Type(member.DeclaringType);
                string name = $"nameof({owner}.{member.Name})";
                string target = member.DeclaringType == null ? $"{result}.{member.Name}" : $"(({owner}){result}).{member.Name}";
                string typeArguments = member.TypeArguments.Count == 0 ? string.Empty : "<" + string.Join(", ", member.TypeArguments.Select(Type)) + ">";
                string memberType = Type(member.MemberTypeDisplay);

                switch (member.Kind)
                {
                    case MemberReadKind.TryGet:
                    {
                        string local = Local(member.Name, locals);
                        Line($"if ({parameter}.TryGet{typeArguments}({name}, out {memberType} {local}))");
                        Line($"    {target} = {local};");
                        break;
                    }
                    case MemberReadKind.TryGetHelper:
                    {
                        string local = Local(member.Name, locals);
                        Line($"if ({Helpers}.{member.Helper}({parameter}, {name}, out {memberType} {local}))");
                        Line($"    {target} = {local};");
                        break;
                    }
                    default:
                    {
                        IEnumerable<string> arguments = new[] { parameter, name }.Concat(member.Arguments.Select(Argument));
                        Line($"{target} = {Helpers}.{member.Helper}{typeArguments}({string.Join(", ", arguments)});");
                        break;
                    }
                }
            }

            if (reader.CallsPostDeserialization)
                Line($"((global::Sparrow.Json.IPostJsonDeserialization){result}).PostDeserialization();");

            Line($"return {result};");
            Close();
        }

        private string Argument(ArgumentModel argument)
        {
            if (argument.Value == null)
                return "null";

            return argument.Kind switch
            {
                ArgumentKind.StringDictionaryAttribute => _stringDictionaryFields[argument.Value],
                ArgumentKind.Converter => _methodNames.TryGetValue(argument.Value, out string? reader) ? reader : $"{Helpers}.CreateEmpty<{Type(argument.Value)}>",
                _ => Type(argument.Value)
            };
        }

        /// <summary>The type as written in the generated file, with BlittableJsonReaderObject as BJRO.</summary>
        private static string Type(string display) => BlittableInTypeName.Replace(display, BlittableAlias);

        private static string Local(string memberName, HashSet<string> locals)
        {
            string name = memberName.TrimStart('@');
            name = char.ToLowerInvariant(name[0]) + name.Substring(1);
            if (SyntaxFacts.GetKeywordKind(name) != SyntaxKind.None || SyntaxFacts.GetContextualKeywordKind(name) != SyntaxKind.None)
                name += "Value";

            string candidate = name;
            for (int i = 2; locals.Add(candidate) == false; i++)
                candidate = name + i;
            return candidate;
        }

        private static string Readable(string typeKey) => typeKey.Replace("global::", string.Empty);

        private void Open()
        {
            Line("{");
            _indent++;
        }

        private void Close()
        {
            _indent--;
            Line("}");
        }

        private void Line(string text = "")
        {
            if (text.Length > 0)
                _builder.Append(' ', _indent * 4).Append(text);
            _builder.Append('\n');
        }
    }
}

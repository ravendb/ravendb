using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Linq;
using AnalyzersTests.Framework;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Raven.SourceGenerators.JsonDeserialization;
using Tests.Infrastructure;
using Xunit;

namespace AnalyzersTests.Generators
{
    /// <summary>
    /// Covers what FastTests.Blittable.GeneratedJsonDeserializerTests cannot: the errors BlittableJsonDeserializerGenerator reports, which
    /// RavenDB itself never triggers, and how much of its work Roslyn reuses after an edit. Whether the generated readers set
    /// every member is checked there.
    /// </summary>
    public class BlittableJsonDeserializerGeneratorTests
    {
        // Stand-ins for the Sparrow types the generator looks for and the generated code calls. The real attribute and helpers
        // are internal to Sparrow, so a test compilation cannot use them.
        private const string SparrowStubs = """
            namespace Sparrow.Json
            {
                [System.AttributeUsage(System.AttributeTargets.Method)]
                internal sealed class BlittableJsonDeserializerAttribute : System.Attribute { }

                internal sealed class BlittableJsonReaderObject
                {
                    public bool TryGet(string name, out string value) { value = null; return false; }
                }

                internal class JsonDeserializationBase
                {
                    internal static System.Collections.Generic.List<T> ToList<T>(BlittableJsonReaderObject json, string name, System.Func<BlittableJsonReaderObject, T> converter) => new();
                    internal static T ToObject<T>(BlittableJsonReaderObject json, string name, System.Func<BlittableJsonReaderObject, T> converter) where T : new() => default;
                }
            }
            """;

        private const string OrderTypes = """
            using System.Collections.Generic;

            namespace App
            {
                public class Order
                {
                    public string Id { get; set; }
                    public List<Line> Lines { get; set; }
                    public Address ShipTo { get; set; }
                }

                public class Line
                {
                    public string Product { get; set; }
                }

                public class Address
                {
                    public string City { get; set; }
                }
            }
            """;

        private const string OrderReaders = """
            using Sparrow.Json;

            namespace App
            {
                internal sealed partial class Readers : JsonDeserializationBase
                {
                    [BlittableJsonDeserializer]
                    public static partial Order Order(BlittableJsonReaderObject json);

                    [BlittableJsonDeserializer]
                    public static partial Line OrderLine(BlittableJsonReaderObject json);

                    [BlittableJsonDeserializer]
                    internal static partial Line SameLine(BlittableJsonReaderObject json);

                    public sealed partial class Nested
                    {
                        [BlittableJsonDeserializer]
                        public static partial Address Address(BlittableJsonReaderObject json);
                    }
                }
            }
            """;

        private const string Unrelated = "namespace App { public static class Unrelated { public static int Value => 1; } }";

        [RavenFact(RavenTestCategory.Core)]
        public void Generated_code_compiles_and_methods_returning_the_same_type_share_one_body()
        {
            (Compilation output, ImmutableArray<Diagnostic> diagnostics, string? generated) = Run(OrderTypes, OrderReaders);

            Assert.Empty(diagnostics);
            Assert.Empty(output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error));
            Assert.Contains("SameLine(BJRO json) => OrderLine(json);", generated);
            Assert.Contains("Address(BJRO json) => global::App.Readers.Read_Address(json);", generated);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Types_with_the_same_name_get_readers_named_after_their_namespaces()
        {
            const string source = """
                using Sparrow.Json;

                namespace App.First { public class Item { public string Name { get; set; } } }
                namespace App.Second { public class Item { public string Name { get; set; } } }

                namespace App
                {
                    public class Pair
                    {
                        public App.First.Item Left { get; set; }
                        public App.Second.Item Right { get; set; }
                    }

                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        [BlittableJsonDeserializer]
                        public static partial Pair Pair(BlittableJsonReaderObject json);
                    }
                }
                """;

            (Compilation output, ImmutableArray<Diagnostic> diagnostics, string? generated) = Run(source);

            Assert.Empty(diagnostics);
            Assert.Empty(output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error));
            Assert.Contains("Read_App_First_Item(", generated);
            Assert.Contains("Read_App_Second_Item(", generated);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Fill_methods_set_the_members_of_the_object_they_are_given()
        {
            const string source = """
                using System.Collections.Generic;
                using Sparrow.Json;

                namespace App
                {
                    public class Entry
                    {
                        public string Tag { get; set; }
                        public List<Note> Notes { get; set; }
                    }

                    public class Note
                    {
                        public string Text { get; set; }
                    }

                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        [BlittableJsonDeserializer]
                        public static partial void Fill(BlittableJsonReaderObject json, Entry entry);

                        [BlittableJsonDeserializer]
                        public static partial void Fill(BlittableJsonReaderObject json, Note note);

                        public sealed partial class Nested
                        {
                            [BlittableJsonDeserializer]
                            public static partial void Fill(BlittableJsonReaderObject json, Entry target);
                        }
                    }
                }
                """;

            (Compilation output, ImmutableArray<Diagnostic> diagnostics, string? generated) = Run(source);

            Assert.Empty(diagnostics);
            Assert.Empty(output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error));
            Assert.Contains("entry.Tag = tag;", generated);
            Assert.Contains("note.Text = text;", generated);
            Assert.Contains("nameof(global::App.Entry.Notes), Read_Note);", generated);
            Assert.Contains("nameof(global::App.Entry.Notes), global::App.Readers.Read_Note);", generated);
            Assert.DoesNotContain("new global::App.Entry()", generated);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Fill_methods_accept_types_a_reader_cannot_create()
        {
            const string source = """
                using Sparrow.Json;

                namespace App
                {
                    public abstract class Shape
                    {
                        public string Name { get; set; }
                    }

                    public class Point
                    {
                        public Point(string label)
                        {
                            Label = label;
                        }

                        public string Label { get; set; }
                    }

                    public class Secret
                    {
                        private Secret()
                        {
                        }

                        public string Text { get; set; }
                    }

                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        [BlittableJsonDeserializer]
                        public static partial void Fill(BlittableJsonReaderObject json, Shape shape);

                        [BlittableJsonDeserializer]
                        public static partial void Fill(BlittableJsonReaderObject json, Point point);

                        [BlittableJsonDeserializer]
                        public static partial void Fill(BlittableJsonReaderObject json, Secret secret);
                    }
                }
                """;

            (Compilation output, ImmutableArray<Diagnostic> diagnostics, string? generated) = Run(source);

            Assert.Empty(diagnostics);
            Assert.Empty(output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error));
            Assert.Contains("shape.Name = name;", generated);
            Assert.Contains("point.Label = label;", generated);
            Assert.Contains("secret.Text = text;", generated);
            Assert.DoesNotContain("NotSupportedException", generated);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Abstract_type_that_is_also_filled_is_reported_where_it_is_created()
        {
            const string source = """
                using System.Collections.Generic;
                using Sparrow.Json;

                namespace App
                {
                    public abstract class Shape
                    {
                        public string Name { get; set; }
                    }

                    public class Drawing
                    {
                        public List<Shape> Shapes { get; set; }
                    }

                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        [BlittableJsonDeserializer]
                        public static partial void Fill(BlittableJsonReaderObject json, Shape shape);

                        [BlittableJsonDeserializer]
                        public static partial Drawing Drawing(BlittableJsonReaderObject json);
                    }
                }
                """;

            (_, ImmutableArray<Diagnostic> diagnostics, string? generated) = Run(source);

            Diagnostic diagnostic = Assert.Single(diagnostics);
            Assert.Equal("RDBJSON003", diagnostic.Id);
            Assert.Contains("it is abstract", diagnostic.GetMessage());
            Assert.Equal("Drawing", source.Substring(diagnostic.Location.SourceSpan.Start, diagnostic.Location.SourceSpan.Length));
            Assert.Contains("shape.Name = name;", generated);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Private_setter_is_reported_with_the_type_that_declares_it()
        {
            const string source = """
                using Sparrow.Json;

                namespace App
                {
                    public class Base
                    {
                        public string Name { get; private set; }
                    }

                    public class Derived : Base
                    {
                    }

                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        [BlittableJsonDeserializer]
                        public static partial Derived Derived(BlittableJsonReaderObject json);
                    }
                }
                """;

            (_, ImmutableArray<Diagnostic> diagnostics, _) = Run(source);

            Diagnostic diagnostic = Assert.Single(diagnostics);
            Assert.Equal("RDBJSON004", diagnostic.Id);
            Assert.Contains("'App.Base.Name'", diagnostic.GetMessage());
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Init_only_setter_is_reported()
        {
            const string source = """
                using Sparrow.Json;

                namespace App
                {
                    public class Settings
                    {
                        public string Name { get; init; }
                    }

                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        [BlittableJsonDeserializer]
                        public static partial Settings Settings(BlittableJsonReaderObject json);
                    }
                }
                """;

            (_, ImmutableArray<Diagnostic> diagnostics, _) = Run(source);

            Diagnostic diagnostic = Assert.Single(diagnostics);
            Assert.Equal("RDBJSON004", diagnostic.Id);
            Assert.Contains("init-only", diagnostic.GetMessage());
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Member_of_an_abstract_type_is_reported_as_unsupported()
        {
            const string source = """
                using Sparrow.Json;

                namespace App
                {
                    public abstract class Shape
                    {
                    }

                    public class Drawing
                    {
                        public Shape Shape { get; set; }
                    }

                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        [BlittableJsonDeserializer]
                        public static partial Drawing Drawing(BlittableJsonReaderObject json);
                    }
                }
                """;

            (_, ImmutableArray<Diagnostic> diagnostics, string? generated) = Run(source);

            Diagnostic diagnostic = Assert.Single(diagnostics);
            Assert.Equal("RDBJSON003", diagnostic.Id);
            Assert.Contains("throw new global::System.NotSupportedException(", generated);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Method_that_does_not_take_a_blittable_object_is_reported()
        {
            const string source = """
                using Sparrow.Json;

                namespace App
                {
                    public class Item
                    {
                    }

                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        [BlittableJsonDeserializer]
                        public static partial Item Item(string json);
                    }
                }
                """;

            (_, ImmutableArray<Diagnostic> diagnostics, string? generated) = Run(source);

            Diagnostic diagnostic = Assert.Single(diagnostics);
            Assert.Equal("RDBJSON001", diagnostic.Id);
            Assert.Null(generated);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Method_in_a_type_that_is_not_partial_is_reported()
        {
            const string source = """
                using Sparrow.Json;

                namespace App
                {
                    public class Item
                    {
                    }

                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        public sealed class Nested
                        {
                            [BlittableJsonDeserializer]
                            public static partial Item Item(BlittableJsonReaderObject json);
                        }
                    }
                }
                """;

            (_, ImmutableArray<Diagnostic> diagnostics, _) = Run(source);

            Diagnostic diagnostic = Assert.Single(diagnostics);
            Assert.Equal("RDBJSON002", diagnostic.Id);
        }

        // Planning walks every type a method reads, so it is too expensive to redo on every keystroke in an IDE. Roslyn reuses the
        // previous result only while the planned models compare by content. Nothing else fails when that breaks, the generator
        // just gets slow.
        [RavenFact(RavenTestCategory.Core)]
        public void Editing_an_unrelated_file_reuses_the_planned_methods()
        {
            StepReasons reasons = RunTwice(unrelatedAfter: Unrelated.Replace("Value => 1", "Value => 2"));

            Assert.NotEmpty(reasons.Roots);
            Assert.All(reasons.Roots, reason => Assert.True(
                reason is IncrementalStepRunReason.Cached or IncrementalStepRunReason.Unchanged,
                $"Planning gave a new value, reason '{reason}', after an edit to a file no method reads. RootModel no longer compares by content."));

            Assert.NotEmpty(reasons.Output);
            Assert.All(reasons.Output, reason => Assert.True(
                reason is IncrementalStepRunReason.Cached or IncrementalStepRunReason.Unchanged,
                $"The source output ran again, reason '{reason}', after an edit to a file no method reads."));
        }

        // The counterpart: the methods and the types they read live in different files, so the reuse must not be per file.
        [RavenFact(RavenTestCategory.Core)]
        public void Editing_a_read_type_in_another_file_plans_the_methods_again()
        {
            StepReasons reasons = RunTwice(typesAfter: OrderTypes.Replace("public string City { get; set; }", "public string City { get; set; } public string Street { get; set; }"));

            Assert.Contains(IncrementalStepRunReason.Modified, reasons.Roots);
            Assert.Contains(IncrementalStepRunReason.Modified, reasons.Output);
        }

        private static (Compilation Output, ImmutableArray<Diagnostic> Diagnostics, string? Generated) Run(params string[] sources)
        {
            CSharpCompilation compilation = Compile(sources.Select(source => Parse(source, path: string.Empty)).ToArray());

            GeneratorDriver driver = CSharpGeneratorDriver.Create([new BlittableJsonDeserializerGenerator().AsSourceGenerator()], parseOptions: ParseOptions);
            driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out Compilation output, out ImmutableArray<Diagnostic> diagnostics);

            string? generated = driver.GetRunResult().GeneratedTrees.SingleOrDefault()?.ToString();
            return (output, diagnostics, generated);
        }

        private sealed record StepReasons(ImmutableArray<IncrementalStepRunReason> Roots, ImmutableArray<IncrementalStepRunReason> Output);

        private static StepReasons RunTwice(string? typesAfter = null, string? unrelatedAfter = null)
        {
            SyntaxTree typesTree = Parse(OrderTypes, "Types.cs");
            SyntaxTree unrelatedTree = Parse(Unrelated, "Unrelated.cs");
            CSharpCompilation compilation = Compile(typesTree, Parse(OrderReaders, "Readers.cs"), unrelatedTree);

            GeneratorDriver driver = CSharpGeneratorDriver.Create(
                [new BlittableJsonDeserializerGenerator().AsSourceGenerator()],
                parseOptions: ParseOptions,
                driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));

            driver = driver.RunGenerators(compilation);

            // Replace trees rather than build a new compilation, so the driver sees an edit to an existing document, as in an IDE.
            CSharpCompilation edited = compilation;
            if (typesAfter != null)
                edited = edited.ReplaceSyntaxTree(typesTree, Parse(typesAfter, "Types.cs"));
            if (unrelatedAfter != null)
                edited = edited.ReplaceSyntaxTree(unrelatedTree, Parse(unrelatedAfter, "Unrelated.cs"));

            GeneratorDriverRunResult result = driver.RunGenerators(edited).GetRunResult();

            return new StepReasons(
                Reasons(result.Results.SelectMany(r => r.TrackedSteps.Where(s => s.Key == BlittableJsonDeserializerGenerator.RootsStepName).SelectMany(s => s.Value))),
                Reasons(result.Results.SelectMany(r => r.TrackedOutputSteps.SelectMany(s => s.Value))));
        }

        private static ImmutableArray<IncrementalStepRunReason> Reasons(IEnumerable<IncrementalGeneratorRunStep> steps) =>
            steps.SelectMany(step => step.Outputs).Select(output => output.Reason).ToImmutableArray();

        private static readonly CSharpParseOptions ParseOptions = new(LanguageVersion.Preview);

        private static SyntaxTree Parse(string source, string path) => CSharpSyntaxTree.ParseText(source, ParseOptions, path);

        private static CSharpCompilation Compile(params SyntaxTree[] trees) =>
            CSharpCompilation.Create(
                "BlittableJsonDeserializerGeneratorTests",
                [Parse(SparrowStubs, "Sparrow.cs"), .. trees],
                References.Value,
                new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

        // The references the analyzer tests use, without Sparrow: its Sparrow.Json types would clash with the stubs.
        private static readonly Lazy<IReadOnlyList<MetadataReference>> References = new(() => RavenAnalyzerTest.MetadataReferences
            .Where(r => r is not PortableExecutableReference { FilePath: { } path } ||
                        string.Equals(Path.GetFileName(path), "Sparrow.dll", StringComparison.OrdinalIgnoreCase) == false)
            .ToList());
    }
}

using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Linq;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;
using Raven.SourceGenerators.JsonDeserialization;
using Tests.Infrastructure;
using Xunit;

namespace AnalyzersTests.Generators
{
    /// <summary>
    /// Covers the shape of the code JsonDeserializerGenerator writes and the errors it reports. Whether the generated readers
    /// read JSON like the runtime routines is covered by FastTests.Blittable.GeneratedJsonDeserializerTests.
    /// </summary>
    public class JsonDeserializerGeneratorTests
    {
        // Stand-ins for the Sparrow types the generator looks for and the generated code calls.
        private const string SparrowStubs = """
            namespace Sparrow.Json
            {
                [System.AttributeUsage(System.AttributeTargets.Method)]
                internal sealed class JsonDeserializerAttribute : System.Attribute { }

                internal sealed class BlittableJsonReaderObject
                {
                    public bool TryGet<T>(string name, out T value) { value = default; return false; }
                    public bool TryGet(string name, out string value) { value = null; return false; }
                }

                internal class JsonDeserializationBase
                {
                    internal static System.Collections.Generic.List<T> ToList<T>(BlittableJsonReaderObject json, string name, System.Func<BlittableJsonReaderObject, T> converter) => new();
                    internal static T ToObject<T>(BlittableJsonReaderObject json, string name, System.Func<BlittableJsonReaderObject, T> converter) where T : new() => default;
                    internal static T CreateEmpty<T>(BlittableJsonReaderObject json) where T : new() => new T();
                }
            }
            """;

        [RavenFact(RavenTestCategory.Core)]
        public void Generated_readers_compile_and_share_one_reader_per_type()
        {
            const string source = """
                using System.Collections.Generic;
                using Sparrow.Json;

                namespace App
                {
                    internal class Order
                    {
                        public string Id { get; set; }
                        public BlittableJsonReaderObject Raw { get; set; }
                        public long Total;
                        public List<Line> Lines { get; set; }
                        public Address ShipTo { get; set; }
                        public List<long> Quantities { get; set; }
                    }

                    public class Line
                    {
                        public string Product { get; set; }
                    }

                    public class Address
                    {
                        public string City { get; set; }
                    }

                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        [JsonDeserializer]
                        public static partial Order Order(BlittableJsonReaderObject json);

                        [JsonDeserializer]
                        public static partial Line OrderLine(BlittableJsonReaderObject json);

                        [JsonDeserializer]
                        internal static partial Line SameLine(BlittableJsonReaderObject json);

                        public sealed partial class Nested
                        {
                            [JsonDeserializer]
                            public static partial Address Address(BlittableJsonReaderObject json);
                        }
                    }
                }
                """;

            (Compilation output, ImmutableArray<Diagnostic> diagnostics, string generated) = Run(source);

            Assert.Empty(diagnostics);
            Assert.Empty(output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error));

            Assert.Contains("using BJRO = global::Sparrow.Json.BlittableJsonReaderObject;", generated);
            Assert.Contains("public static partial global::App.Order Order(BJRO json)", generated);
            Assert.Contains("if (json.TryGet<BJRO>(nameof(global::App.Order.Raw), out BJRO raw))", generated);
            Assert.Contains("ToList<global::App.Line>(json, nameof(global::App.Order.Lines), OrderLine)", generated);
            Assert.Contains("ToObject<global::App.Address>(json, nameof(global::App.Order.ShipTo), Read_Address)", generated);
            Assert.Contains("ToList<long>(json, nameof(global::App.Order.Quantities), global::Sparrow.Json.JsonDeserializationBase.CreateEmpty<long>)", generated);
            Assert.Contains("private static global::App.Address Read_Address(BJRO json)", generated);
            Assert.Contains("internal static partial global::App.Line SameLine(BJRO json) => OrderLine(json);", generated);
            Assert.Contains("public static partial global::App.Address Address(BJRO json) => global::App.Readers.Read_Address(json);", generated);
            Assert.Contains("if (json.TryGet<long>(nameof(global::App.Order.Total), out long total))", generated);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Inherited_member_named_like_the_alias_keeps_the_full_type_name()
        {
            const string source = """
                using Sparrow.Json;

                namespace App
                {
                    public class Item
                    {
                        public string Name { get; set; }
                    }

                    internal class ReadersBase : JsonDeserializationBase
                    {
                        public static int BJRO;
                    }

                    internal sealed partial class Readers : ReadersBase
                    {
                        [JsonDeserializer]
                        public static partial Item Item(BlittableJsonReaderObject json);
                    }
                }
                """;

            AssertFullTypeNameIsWritten(source);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Type_named_like_the_alias_in_an_enclosing_namespace_keeps_the_full_type_name()
        {
            const string source = """
                using Sparrow.Json;

                namespace App
                {
                    public class BJRO
                    {
                    }

                    public class Item
                    {
                        public string Name { get; set; }
                    }
                }

                namespace App.Json
                {
                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        [JsonDeserializer]
                        public static partial Item Item(BlittableJsonReaderObject json);
                    }
                }
                """;

            AssertFullTypeNameIsWritten(source);
        }

        private static void AssertFullTypeNameIsWritten(string source)
        {
            (Compilation output, ImmutableArray<Diagnostic> diagnostics, string generated) = Run(source);

            Assert.Empty(diagnostics);
            Assert.Empty(output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error));
            Assert.DoesNotContain("using BJRO", generated);
            Assert.Contains("public static partial global::App.Item Item(global::Sparrow.Json.BlittableJsonReaderObject json)", generated);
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
                        [JsonDeserializer]
                        public static partial Pair Pair(BlittableJsonReaderObject json);
                    }
                }
                """;

            (Compilation output, ImmutableArray<Diagnostic> diagnostics, string generated) = Run(source);

            Assert.Empty(diagnostics);
            Assert.Empty(output.GetDiagnostics().Where(d => d.Severity == DiagnosticSeverity.Error));
            Assert.Contains("Read_App_First_Item(", generated);
            Assert.Contains("Read_App_Second_Item(", generated);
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
                        [JsonDeserializer]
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

                namespace System.Runtime.CompilerServices { internal static class IsExternalInit { } }

                namespace App
                {
                    public class Settings
                    {
                        public string Name { get; init; }
                    }

                    internal sealed partial class Readers : JsonDeserializationBase
                    {
                        [JsonDeserializer]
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
                        [JsonDeserializer]
                        public static partial Drawing Drawing(BlittableJsonReaderObject json);
                    }
                }
                """;

            (_, ImmutableArray<Diagnostic> diagnostics, string generated) = Run(source);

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
                        [JsonDeserializer]
                        public static partial Item Item(string json);
                    }
                }
                """;

            (_, ImmutableArray<Diagnostic> diagnostics, string generated) = Run(source);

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
                            [JsonDeserializer]
                            public static partial Item Item(BlittableJsonReaderObject json);
                        }
                    }
                }
                """;

            (_, ImmutableArray<Diagnostic> diagnostics, _) = Run(source);

            Diagnostic diagnostic = Assert.Single(diagnostics);
            Assert.Equal("RDBJSON002", diagnostic.Id);
        }

        private static (Compilation Output, ImmutableArray<Diagnostic> Diagnostics, string Generated) Run(string source)
        {
            CSharpParseOptions parseOptions = new(LanguageVersion.Preview);
            CSharpCompilation compilation = CSharpCompilation.Create(
                assemblyName: "JsonDeserializerGeneratorTests",
                syntaxTrees: [CSharpSyntaxTree.ParseText(SparrowStubs, parseOptions), CSharpSyntaxTree.ParseText(source, parseOptions)],
                references: FrameworkReferences.Value,
                options: new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

            GeneratorDriver driver = CSharpGeneratorDriver.Create([new JsonDeserializerGenerator().AsSourceGenerator()], parseOptions: parseOptions);
            driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out Compilation output, out ImmutableArray<Diagnostic> diagnostics);

            string generated = driver.GetRunResult().GeneratedTrees.SingleOrDefault()?.ToString();
            return (output, diagnostics, generated);
        }

        private static readonly Lazy<IReadOnlyList<MetadataReference>> FrameworkReferences = new(() =>
            ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES"))
            .Split(Path.PathSeparator)
            .Where(path => Path.GetFileName(path) is "System.Runtime.dll" or "System.Private.CoreLib.dll" or "System.Collections.dll" or "netstandard.dll")
            .Select(path => (MetadataReference)MetadataReference.CreateFromFile(path))
            .ToList());
    }
}

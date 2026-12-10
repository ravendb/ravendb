using System.Collections.Immutable;
using System.Linq;
using Microsoft.CodeAnalysis;
using FastTests;
using Microsoft.CodeAnalysis.CSharp;
using Raven.Json.SourceGenerators;
using Tests.Infrastructure;
using Xunit;

namespace AnalyzersTests.Generators
{
    public class JsonDeserializerGeneratorTests(ITestOutputHelper output) : NoDisposalNeeded(output)
    {
        private const string SparrowStubs = """
            namespace Sparrow.Json
            {
                [System.AttributeUsage(System.AttributeTargets.Class)]
                internal sealed class GenerateJsonDeserializersAttribute : System.Attribute
                {
                }

                internal sealed class ForceJsonSerializationAttribute : System.Attribute
                {
                }

                public sealed class JsonDeserializationIgnoreAttribute : System.Attribute
                {
                }

                internal sealed class CreateFromBlittableJsonAttribute : System.Attribute
                {
                }

                public sealed class BlittableJsonReaderObject
                {
                }

                public class JsonDeserializationBase
                {
                }
            }
            """;

        [RavenFact(RavenTestCategory.ClientApi)]
        public void InheritedPrivateAccessorsAreHiddenLikeReflection()
        {
            var (source, diagnostics) = Generate("""
                namespace App
                {
                    public class Base
                    {
                        public string InheritedPrivateSetter { get; private set; }

                        public string InheritedPrivateGetter { private get; set; }
                    }

                    public sealed class Derived : Base
                    {
                        public string OwnPrivateSetter { get; private set; }
                    }

                    [Sparrow.Json.GenerateJsonDeserializers]
                    internal sealed partial class Holder : Sparrow.Json.JsonDeserializationBase
                    {
                        public static partial System.Func<Sparrow.Json.BlittableJsonReaderObject, Derived> ReadDerived { get; }
                    }
                }
                """);

            Assert.Empty(diagnostics);
            Assert.DoesNotContain("InheritedPrivateSetter", source);
            Assert.Contains("\"InheritedPrivateGetter\"", source);
            Assert.Contains("\"OwnPrivateSetter\"", source);
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void ForcedReadOnlyFieldIsReportedAsUnsupported()
        {
            var (_, diagnostics) = Generate("""
                namespace App
                {
                    public sealed class WithReadOnlyField
                    {
                        [Sparrow.Json.ForceJsonSerialization]
                        internal readonly string Value;
                    }

                    [Sparrow.Json.GenerateJsonDeserializers]
                    internal sealed partial class Holder : Sparrow.Json.JsonDeserializationBase
                    {
                        public static partial System.Func<Sparrow.Json.BlittableJsonReaderObject, WithReadOnlyField> ReadWithReadOnlyField { get; }
                    }
                }
                """);

            Assert.Contains(diagnostics, d => d.Id == "RVNJSON001" && d.GetMessage().Contains("App.WithReadOnlyField.Value"));
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void AttributesOnOverriddenPropertiesApplyLikeReflection()
        {
            var (source, diagnostics) = Generate("""
                namespace App
                {
                    public class Base
                    {
                        [Sparrow.Json.JsonDeserializationIgnore]
                        public virtual string Ignored { get; set; }

                        [Sparrow.Json.ForceJsonSerialization]
                        public virtual string Forced { internal get; set; }
                    }

                    public sealed class Derived : Base
                    {
                        public override string Ignored { get; set; }

                        public override string Forced { internal get; set; }
                    }

                    [Sparrow.Json.GenerateJsonDeserializers]
                    internal sealed partial class Holder : Sparrow.Json.JsonDeserializationBase
                    {
                        public static partial System.Func<Sparrow.Json.BlittableJsonReaderObject, Derived> ReadDerived { get; }
                    }
                }
                """);

            Assert.Empty(diagnostics);
            Assert.DoesNotContain("\"Ignored\"", source);
            Assert.Contains("\"Forced\"", source);
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void NewPropertyOfAnotherTypeKeepsTheBasePropertyLikeReflection()
        {
            var (source, diagnostics) = Generate("""
                namespace App
                {
                    public class Base
                    {
                        public string Value { get; set; }
                    }

                    public sealed class Derived : Base
                    {
                        public new int Value => 1;
                    }

                    [Sparrow.Json.GenerateJsonDeserializers]
                    internal sealed partial class Holder : Sparrow.Json.JsonDeserializationBase
                    {
                        public static partial System.Func<Sparrow.Json.BlittableJsonReaderObject, Derived> ReadDerived { get; }
                    }
                }
                """);

            Assert.Empty(diagnostics);
            Assert.Contains("((global::App.Base)result).Value", source);
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void AbstractClassWithFactoryIsCreatedThroughTheFactory()
        {
            var (source, diagnostics) = Generate("""
                namespace App
                {
                    [Sparrow.Json.CreateFromBlittableJson]
                    public abstract class Shape
                    {
                        internal static Shape CreateFromBlittableJson(Sparrow.Json.BlittableJsonReaderObject json) => null;
                    }

                    [Sparrow.Json.GenerateJsonDeserializers]
                    internal sealed partial class Holder : Sparrow.Json.JsonDeserializationBase
                    {
                        public static partial System.Func<Sparrow.Json.BlittableJsonReaderObject, Shape> ReadShape { get; }
                    }
                }
                """);

            Assert.Empty(diagnostics);
            Assert.Contains("global::App.Shape.CreateFromBlittableJson(json)", source);
        }

        [RavenTheory(RavenTestCategory.ClientApi)]
        [InlineData("string[]")]
        [InlineData("double[]")]
        [InlineData("System.Collections.Generic.List<string>")]
        [InlineData("System.Collections.Generic.Dictionary<string, string[]>")]
        [InlineData("System.Collections.Generic.Dictionary<string, double[]>")]
        [InlineData("System.DayOfWeek")]
        [InlineData("long")]
        public void StringKeyedDictionaryHelpersRejectOtherKeys(string valueType)
        {
            var (_, diagnostics) = Generate($$"""
                namespace App
                {
                    public sealed class WithMap
                    {
                        public System.Collections.Generic.Dictionary<int, {{valueType}}> Map { get; set; }
                    }

                    [Sparrow.Json.GenerateJsonDeserializers]
                    internal sealed partial class Holder : Sparrow.Json.JsonDeserializationBase
                    {
                        public static partial System.Func<Sparrow.Json.BlittableJsonReaderObject, WithMap> ReadWithMap { get; }
                    }
                }
                """);

            Assert.Contains(diagnostics, d => d.Id == "RVNJSON001" && d.GetMessage().Contains("App.WithMap.Map"));
        }

        [RavenTheory(RavenTestCategory.ClientApi)]
        [InlineData("public static partial class Outer { [Sparrow.Json.GenerateJsonDeserializers] internal sealed partial class Holder : Sparrow.Json.JsonDeserializationBase { } }")]
        [InlineData("[Sparrow.Json.GenerateJsonDeserializers] internal sealed partial class Holder<T> : Sparrow.Json.JsonDeserializationBase { }")]
        public void NestedOrGenericHolderIsReported(string holder)
        {
            var (_, diagnostics) = Generate($$"""
                namespace App
                {
                    {{holder}}
                }
                """);

            Assert.Contains(diagnostics, d => d.Id == "RVNJSON001" && d.GetMessage().Contains("top-level, non-generic"));
        }

        private static (string Source, ImmutableArray<Diagnostic> Diagnostics) Generate(string source)
        {
            var parseOptions = new CSharpParseOptions(LanguageVersion.Preview);
            var compilation = CSharpCompilation.Create(
                "JsonDeserializerGeneratorTests",
                [CSharpSyntaxTree.ParseText(SparrowStubs, parseOptions), CSharpSyntaxTree.ParseText(source, parseOptions)],
                [MetadataReference.CreateFromFile(typeof(object).Assembly.Location)],
                new CSharpCompilationOptions(OutputKind.DynamicallyLinkedLibrary));

            GeneratorDriver driver = CSharpGeneratorDriver.Create([new JsonDeserializerGenerator().AsSourceGenerator()], parseOptions: parseOptions);
            GeneratorDriverRunResult result = driver.RunGenerators(compilation).GetRunResult();

            return (string.Join("\n", result.GeneratedTrees.Select(tree => tree.ToString())), result.Diagnostics);
        }
    }
}

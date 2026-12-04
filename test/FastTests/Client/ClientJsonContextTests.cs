using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Runtime.Serialization;
using System.Text.Json;
using System.Text.Json.Serialization;
using Raven.Client.Documents.Conventions;
using Raven.Client.Json.Serialization.SystemTextJson;
using Raven.Client.Json.Serialization.SystemTextJson.Internal.Converters;
using Sparrow.Json;
using Sparrow.Json.Sync;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Client
{
    public class ClientJsonContextTests : NoDisposalNeeded
    {
        private const int MaxDepth = 3;

        public ClientJsonContextTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void ClientContextProducesTheSameJsonAsReflection()
        {
            var generated = CreateConventions(useContext: true);
            var reflection = CreateConventions(useContext: false);
            var failures = new List<string>();
            var orderOnly = new List<string>();
            var compared = 0;

            using (var context = JsonOperationContext.ShortTermSingleUse())
            {
                foreach (var type in ContextTypes())
                {
                    foreach (var (label, instance) in Instances(type))
                    {
                        var expected = Serialize(reflection, instance, context);
                        var actual = Serialize(generated, instance, context);
                        compared++;

                        if (expected.Error != null || actual.Error != null)
                        {
                            if (expected.Error?.GetType() != actual.Error?.GetType())
                                failures.Add($"{type.Name} ({label}) serialize: reflection {Describe(expected.Error)}, context {Describe(actual.Error)}");
                            continue;
                        }

                        CompareJson(type.Name, label, "serialize", expected.Json, actual.Json, failures, orderOnly);

                        var fromReflection = RoundTrip(reflection, reflection, type, expected.Json, context);
                        var fromContext = RoundTrip(generated, reflection, type, expected.Json, context);
                        if (fromReflection.Error != null || fromContext.Error != null)
                        {
                            if (fromReflection.Error?.GetType() != fromContext.Error?.GetType())
                                failures.Add($"{type.Name} ({label}) deserialize: reflection {Describe(fromReflection.Error)}, context {Describe(fromContext.Error)}");
                            continue;
                        }

                        if (IsNondeterministic(reflection, type, expected.Json, context))
                        {
                            orderOnly.Add($"{type.Name} ({label}, deserialize): skipped, reflection output varies between runs");
                            continue;
                        }

                        CompareJson(type.Name, label, "deserialize", fromReflection.Json, fromContext.Json, failures, orderOnly);
                    }
                }
            }

            foreach (var line in orderOnly)
                Output.WriteLine(line);

            Assert.True(compared > 0, "No client context type was compared");
            Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void EmptyStringNullableConverterHasCompiledConvertersForClientTypes()
        {
            var known = EmptyStringNullableConverter.KnownUnderlyingTypes.ToHashSet();
            var missing = new SortedSet<string>();

            foreach (var type in ReachableTypes())
            {
                var underlying = Nullable.GetUnderlyingType(type);
                if (underlying != null && (underlying.IsEnum || underlying == typeof(bool) || underlying == typeof(Guid) || underlying == typeof(TimeSpan)) && known.Contains(underlying) == false)
                    missing.Add(underlying.FullName);
            }

            Assert.True(missing.Count == 0, "Add these to EmptyStringNullableConverter's compiled converters: " + string.Join(", ", missing));
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void TypeNameConverterHasCompiledDictionaryKeysForClientTypes()
        {
            var known = TypeNameConverter.KnownDictionaryKeyTypes.ToHashSet();
            var missing = new SortedSet<string>();

            foreach (var type in ReachableTypes())
            {
                var dictionary = type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IDictionary<,>)
                    ? type
                    : type.GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IDictionary<,>));
                if (dictionary == null)
                    continue;

                var keyType = dictionary.GetGenericArguments()[0];
                if (keyType != typeof(string) && keyType != typeof(object) && known.Contains(keyType) == false)
                    missing.Add($"{keyType.FullName} (in {type.Name})");
            }

            Assert.True(missing.Count == 0, "Add these to TypeNameConverter's compiled dictionary keys: " + string.Join(", ", missing));
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void DictionaryComparerKeepersAreCompiledForClientTypes()
        {
            var known = RavenJsonTypeInfoResolver.KnownComparerKeeperTypes.ToHashSet();
            var missing = new SortedSet<string>();

            foreach (var type in ReachableTypes())
            {
                if (type.IsGenericType == false || type.GetGenericTypeDefinition() != typeof(Dictionary<,>))
                    continue;

                if (type.GetGenericArguments().Any(argument => argument.IsValueType) && known.Contains(type) == false)
                    missing.Add(type.ToString());
            }

            Assert.True(missing.Count == 0, "Add these to RavenJsonTypeInfoResolver's compiled comparer keepers: " + string.Join(", ", missing));
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void ClientConvertersOfDictionaryKeyTypesHandlePropertyNames()
        {
            var options = ((SystemTextJsonSerializationConventions)CreateConventions(useContext: true).Serialization).Options;
            var missing = new SortedSet<string>();

            foreach (var keyType in TypeNameConverter.KnownDictionaryKeyTypes)
            {
                var converterType = options.GetConverter(keyType).GetType();
                if (converterType.Assembly != typeof(TypeNameConverter).Assembly)
                    continue;

                foreach (var method in new[] { nameof(JsonConverter<int>.ReadAsPropertyName), nameof(JsonConverter<int>.WriteAsPropertyName) })
                {
                    if (converterType.GetMethod(method)?.DeclaringType != converterType)
                        missing.Add($"{converterType.Name}.{method} ({keyType.Name})");
                }
            }

            Assert.True(missing.Count == 0, "Override these so dictionary keys work without the reflection fallback: " + string.Join(", ", missing));

            using (var context = JsonOperationContext.ShortTermSingleUse())
            {
                var conventions = CreateConventions(useContext: true);
                var json = conventions.Serialization.DefaultConverter.ToBlittable(new Dictionary<string, object>
                {
                    ["Ints"] = new Dictionary<int, string> { [1] = "a", [-2] = "b" },
                    ["Decimals"] = new Dictionary<decimal, string> { [1.5m] = "c" },
                    ["Chars"] = new Dictionary<char, string> { ['x'] = "d" }
                }, context).ToString();

                Assert.Contains("\"1\":\"a\"", json);
                Assert.Contains("\"-2\":\"b\"", json);
                Assert.Contains("\"1.5\":\"c\"", json);
                Assert.Contains("\"x\":\"d\"", json);
            }
        }

        public enum KeyKind
        {
            First,
            [EnumMember(Value = "second-kind")]
            Second
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void SerializedDictionaryKeysMatchConverterKeys()
        {
            var options = ((SystemTextJsonSerializationConventions)CreateConventions(useContext: false).Serialization).Options;
            var converter = (JsonConverter<KeyKind>)options.GetConverter(typeof(KeyKind));

            foreach (var key in new[] { KeyKind.First, KeyKind.Second, (KeyKind)7 })
            {
                var expected = WriteObject(writer => converter.WriteAsPropertyName(writer, key, options));
                var actual = WriteObject(writer => TypeNameConverter.WriteSerializedKey(writer, key, typeof(KeyKind), options));
                Assert.Equal(expected, actual);

                var reader = new Utf8JsonReader(System.Text.Encoding.UTF8.GetBytes(actual));
                reader.Read();
                reader.Read();
                Assert.Equal(key, TypeNameConverter.ReadSerializedKey(ref reader, typeof(KeyKind), options));
            }
        }

        private static string WriteObject(Action<Utf8JsonWriter> writeName)
        {
            using (var stream = new System.IO.MemoryStream())
            {
                using (var writer = new Utf8JsonWriter(stream))
                {
                    writer.WriteStartObject();
                    writeName(writer);
                    writer.WriteNumberValue(1);
                    writer.WriteEndObject();
                }

                return System.Text.Encoding.UTF8.GetString(stream.ToArray());
            }
        }

        private static IEnumerable<Type> ReachableTypes()
        {
            var visited = new HashSet<Type>();
            var queue = new Queue<Type>(ContextTypes());

            while (queue.Count > 0)
            {
                var type = queue.Dequeue();
                if (type == null || visited.Add(type) == false || type.IsPrimitive || type == typeof(string))
                    continue;

                yield return type;

                if (Nullable.GetUnderlyingType(type) != null)
                    continue;

                if (type.IsArray)
                {
                    queue.Enqueue(type.GetElementType());
                    continue;
                }

                if (type.IsGenericType)
                {
                    foreach (var argument in type.GetGenericArguments())
                        queue.Enqueue(argument);
                }

                if (type.IsEnum || type.Namespace?.StartsWith("System") == true)
                    continue;

                foreach (var property in type.GetProperties(BindingFlags.Public | BindingFlags.Instance))
                    queue.Enqueue(property.PropertyType);
                foreach (var field in type.GetFields(BindingFlags.Public | BindingFlags.Instance))
                    queue.Enqueue(field.FieldType);
            }
        }

        private static DocumentConventions CreateConventions(bool useContext)
        {
            return new DocumentConventions
            {
                Serialization = new SystemTextJsonSerializationConventions { UseClientSourceGenerationContext = useContext }
            };
        }

        private static IEnumerable<Type> ContextTypes()
        {
            return typeof(RavenClientJsonContext).GetCustomAttributesData()
                .Where(a => a.AttributeType == typeof(JsonSerializableAttribute))
                .Select(a => (Type)a.ConstructorArguments[0].Value)
                .Where(t => t.Assembly == typeof(RavenClientJsonContext).Assembly)
                .Distinct();
        }

        private static IEnumerable<(string Label, object Instance)> Instances(Type type)
        {
            var empty = Create(type);
            if (empty == null)
                yield break;

            yield return ("default", empty);

            var populated = Create(type);
            Populate(populated, type, 0);
            yield return ("populated", populated);
        }

        private static (string Json, Exception Error) Serialize(DocumentConventions conventions, object instance, JsonOperationContext context)
        {
            try
            {
                return (conventions.Serialization.DefaultConverter.ToBlittable(instance, context).ToString(), null);
            }
            catch (Exception e)
            {
                return (null, e);
            }
        }

        private static (string Json, Exception Error) RoundTrip(DocumentConventions reader, DocumentConventions writer, Type type, string json, JsonOperationContext context)
        {
            try
            {
                var blittable = context.Sync.ReadForMemory(json, "client-context");
                var value = reader.Serialization.DefaultConverter.FromBlittable(type, blittable);
                return (writer.Serialization.DefaultConverter.ToBlittable(value, context).ToString(), null);
            }
            catch (Exception e)
            {
                return (null, e);
            }
        }

        private static bool IsNondeterministic(DocumentConventions reflection, Type type, string json, JsonOperationContext context)
        {
            var first = RoundTrip(reflection, reflection, type, json, context);
            System.Threading.Thread.Sleep(2);
            var second = RoundTrip(reflection, reflection, type, json, context);
            return first.Json != second.Json;
        }

        private static void CompareJson(string type, string label, string direction, string expected, string actual, List<string> failures, List<string> orderOnly)
        {
            if (expected == actual)
                return;

            using var left = JsonDocument.Parse(expected);
            using var right = JsonDocument.Parse(actual);
            var difference = FindDifference(left.RootElement, right.RootElement, "$");
            if (difference == null)
                orderOnly.Add($"{type} ({label}, {direction}): property order differs");
            else
                failures.Add($"{type} ({label}) {direction}: {difference}");
        }

        private static string FindDifference(JsonElement expected, JsonElement actual, string path)
        {
            if (expected.ValueKind != actual.ValueKind)
                return $"{path}: {expected.ValueKind} vs {actual.ValueKind} ({Trim(expected)} vs {Trim(actual)})";

            switch (expected.ValueKind)
            {
                case JsonValueKind.Object:
                    var right = actual.EnumerateObject().ToDictionary(p => p.Name, p => p.Value);
                    foreach (var property in expected.EnumerateObject())
                    {
                        if (right.Remove(property.Name, out var value) == false)
                            return $"{path}.{property.Name}: missing in context output";

                        var inner = FindDifference(property.Value, value, $"{path}.{property.Name}");
                        if (inner != null)
                            return inner;
                    }

                    return right.Count == 0 ? null : $"{path}: extra in context output: {string.Join(", ", right.Keys)}";
                case JsonValueKind.Array:
                    var leftItems = expected.EnumerateArray().ToList();
                    var rightItems = actual.EnumerateArray().ToList();
                    if (leftItems.Count != rightItems.Count)
                        return $"{path}: {leftItems.Count} vs {rightItems.Count} items";

                    for (var i = 0; i < leftItems.Count; i++)
                    {
                        var inner = FindDifference(leftItems[i], rightItems[i], $"{path}[{i}]");
                        if (inner != null)
                            return inner;
                    }

                    return null;
                default:
                    return expected.GetRawText() == actual.GetRawText() ? null : $"{path}: {Trim(expected)} vs {Trim(actual)}";
            }
        }

        private static string Trim(JsonElement element)
        {
            var text = element.GetRawText();
            return text.Length > 80 ? text[..80] + "..." : text;
        }

        private static string Describe(Exception e) => e == null ? "succeeded" : $"threw {e.GetType().Name}: {e.Message.Split('\n')[0]}";

        private static object Create(Type type)
        {
            if (type.IsAbstract || type.IsInterface || type.ContainsGenericParameters)
                return null;

            try
            {
                return Activator.CreateInstance(type, nonPublic: true);
            }
            catch
            {
                return null;
            }
        }

        private static void Populate(object instance, Type type, int depth)
        {
            foreach (var property in type.GetProperties(BindingFlags.Public | BindingFlags.Instance))
            {
                if (property.CanWrite == false || property.GetSetMethod() == null || property.GetIndexParameters().Length > 0)
                    continue;

                TrySet(() => property.SetValue(instance, Sample(property.PropertyType, property.Name, depth)));
            }

            foreach (var field in type.GetFields(BindingFlags.Public | BindingFlags.Instance))
            {
                if (field.IsInitOnly)
                    continue;

                TrySet(() => field.SetValue(instance, Sample(field.FieldType, field.Name, depth)));
            }
        }

        private static void TrySet(Action set)
        {
            try
            {
                set();
            }
            catch
            {
            }
        }

        private static object Sample(Type type, string seed, int depth)
        {
            var underlying = Nullable.GetUnderlyingType(type) ?? type;

            if (underlying == typeof(string))
                return seed + "-value";
            if (underlying == typeof(bool))
                return true;
            if (underlying == typeof(int))
                return 42;
            if (underlying == typeof(long))
                return 42L;
            if (underlying == typeof(short))
                return (short)42;
            if (underlying == typeof(byte))
                return (byte)42;
            if (underlying == typeof(uint))
                return 42U;
            if (underlying == typeof(ulong))
                return 42UL;
            if (underlying == typeof(double))
                return 1.5;
            if (underlying == typeof(float))
                return 1.5F;
            if (underlying == typeof(decimal))
                return 1.5M;
            if (underlying == typeof(char))
                return 'c';
            if (underlying == typeof(Guid))
                return new Guid("3f2504e0-4f89-11d3-9a0c-0305e82c3301");
            if (underlying == typeof(DateTime))
                return new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc);
            if (underlying == typeof(DateTimeOffset))
                return new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);
            if (underlying == typeof(TimeSpan))
                return new TimeSpan(1, 2, 3);
            if (underlying.IsEnum)
            {
                var values = Enum.GetValues(underlying);
                return values.Length == 0 ? null : values.GetValue(values.Length - 1);
            }

            if (depth >= MaxDepth || underlying == typeof(object) || underlying.IsInterface && underlying.IsGenericType == false)
                return null;

            if (underlying.IsArray)
            {
                var element = underlying.GetElementType();
                var array = Array.CreateInstance(element, 1);
                array.SetValue(Sample(element, seed, depth + 1), 0);
                return array;
            }

            if (underlying.IsGenericType)
            {
                var definition = underlying.GetGenericTypeDefinition();
                var arguments = underlying.GetGenericArguments();

                if (arguments.Length == 2 && typeof(IDictionary).IsAssignableFrom(typeof(Dictionary<,>).MakeGenericType(arguments)) &&
                    (definition == typeof(Dictionary<,>) || definition == typeof(IDictionary<,>) || definition == typeof(IReadOnlyDictionary<,>)))
                {
                    var dictionary = (IDictionary)Activator.CreateInstance(typeof(Dictionary<,>).MakeGenericType(arguments));
                    var key = Sample(arguments[0], "key", depth + 1);
                    if (key != null)
                        dictionary[key] = Sample(arguments[1], seed, depth + 1);
                    return dictionary;
                }

                if (arguments.Length == 1 && (definition == typeof(List<>) || definition == typeof(IList<>) || definition == typeof(ICollection<>) ||
                                              definition == typeof(IEnumerable<>) || definition == typeof(IReadOnlyList<>) || definition == typeof(IReadOnlyCollection<>)))
                {
                    var list = (IList)Activator.CreateInstance(typeof(List<>).MakeGenericType(arguments));
                    list.Add(Sample(arguments[0], seed, depth + 1));
                    return list;
                }

                if (arguments.Length == 1 && (definition == typeof(HashSet<>) || definition == typeof(ISet<>)))
                {
                    var set = Activator.CreateInstance(typeof(HashSet<>).MakeGenericType(arguments));
                    set.GetType().GetMethod("Add")!.Invoke(set, [Sample(arguments[0], seed, depth + 1)]);
                    return set;
                }
            }

            var nested = Create(underlying);
            if (nested != null && underlying.IsPrimitive == false)
                Populate(nested, underlying, depth + 1);
            return nested;
        }
    }
}

using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using Raven.Client.Json.Serialization;
using Raven.Server.Json;
using Raven.Server.ServerWide;
using Raven.Server.ServerWide.Commands;
using Sparrow;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Blittable
{
    /// <summary>
    /// The [JsonDeserializer] methods are written by Raven.SourceGenerators. They must read JSON exactly like the routines
    /// JsonDeserializationBase.GenerateJsonDeserializationRoutine builds at runtime, so every one of them is compared with that routine.
    /// </summary>
    public class GeneratedJsonDeserializerTests(ITestOutputHelper output) : NoDisposalNeeded(output)
    {
        private const int MaxSampleDepth = 4;

        private static readonly Type[] DeserializationClasses =
        [
            typeof(JsonDeserializationClient),
            typeof(JsonDeserializationServer),
            typeof(JsonDeserializationCluster)
        ];

        private static readonly MethodInfo GenerateRoutine = typeof(JsonDeserializationBase)
            .GetMethod(nameof(JsonDeserializationBase.GenerateJsonDeserializationRoutine), BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic);

        internal static IEnumerable<MethodInfo> GetDeserializerMethods()
        {
            foreach (Type type in DeserializationClasses)
            {
                foreach (MethodInfo method in GetDeserializerMethods(type))
                    yield return method;
            }
        }

        private static IEnumerable<MethodInfo> GetDeserializerMethods(Type type)
        {
            foreach (MethodInfo method in type.GetMethods(BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
            {
                if (method.IsDefined(typeof(JsonDeserializerAttribute)))
                    yield return method;
            }

            foreach (Type nested in type.GetNestedTypes(BindingFlags.Public | BindingFlags.NonPublic))
            {
                foreach (MethodInfo method in GetDeserializerMethods(nested))
                    yield return method;
            }
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Every_deserialization_class_declares_deserializer_methods()
        {
            foreach (Type type in DeserializationClasses)
                Assert.NotEmpty(GetDeserializerMethods(type));

            Assert.Contains(GetDeserializerMethods(typeof(JsonDeserializationServer)), m => m.DeclaringType == typeof(JsonDeserializationServer.Parameters));
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Generated_deserializers_read_empty_json_like_runtime_routines()
        {
            AssertAllMatchRuntime(sample: false);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Generated_deserializers_read_every_member_like_runtime_routines()
        {
            AssertAllMatchRuntime(sample: true);
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Generated_cluster_commands_read_json_like_runtime_routines()
        {
            using (JsonOperationContext context = JsonOperationContext.ShortTermSingleUse())
            {
                List<string> failures = new();

                foreach ((string name, Func<BlittableJsonReaderObject, CommandBase> read) in JsonDeserializationCluster.Commands)
                {
                    Type commandType = read.Method.ReturnType;
                    Assert.Equal(name, commandType.Name);

                    foreach (bool sample in new[] { false, true })
                    {
                        using (BlittableJsonReaderObject json = context.ReadObject(sample ? CreateSample(commandType, 0, new HashSet<Type>()) : new DynamicJsonValue(), "command"))
                        {
                            string failure = Compare(commandType, j => read(j), json);
                            if (failure != null)
                                failures.Add($"{name} ({(sample ? "sample" : "empty")} json): {failure}");
                        }
                    }
                }

                Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
            }
        }

        private void AssertAllMatchRuntime(bool sample)
        {
            using (JsonOperationContext context = JsonOperationContext.ShortTermSingleUse())
            {
                List<string> failures = new();
                int compared = 0;

                foreach (MethodInfo method in GetDeserializerMethods())
                {
                    Type type = method.ReturnType;
                    DynamicJsonValue djv = sample ? CreateSample(type, 0, new HashSet<Type>()) : new DynamicJsonValue();

                    using (BlittableJsonReaderObject json = context.ReadObject(djv, method.Name))
                    {
                        string failure = Compare(type, j => method.Invoke(null, [j]), json);
                        if (failure != null)
                            failures.Add($"{method.DeclaringType.Name}.{method.Name}: {failure}");
                    }

                    compared++;
                }

                Assert.True(compared > 300, $"Expected to compare all deserializer methods, but compared only {compared}");
                Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
            }
        }

        // Returns null when the generated reader behaves like the runtime routine, otherwise what differs.
        private static string Compare(Type type, Func<BlittableJsonReaderObject, object> generated, BlittableJsonReaderObject json)
        {
            Delegate runtime = (Delegate)GenerateRoutine.MakeGenericMethod(type).Invoke(null, null);

            (object runtimeResult, Exception runtimeError) = Run(j => runtime.DynamicInvoke(j), json);
            (object generatedResult, Exception generatedError) = Run(generated, json);

            if (runtimeError != null || generatedError != null)
            {
                if (runtimeError == null || generatedError == null)
                    return $"runtime {Describe(runtimeError)}, generated {Describe(generatedError)}";

                if (runtimeError.GetType() != generatedError.GetType() || runtimeError.Message != generatedError.Message)
                    return $"runtime {Describe(runtimeError)}, generated {Describe(generatedError)}";

                return null;
            }

            // Some members get a value that differs on every construction (DateTime.UtcNow, Guid.NewGuid()),
            // differences that show up between two runtime results are not differences of the readers.
            (object secondRuntimeResult, _) = Run(j => runtime.DynamicInvoke(j), json);
            HashSet<string> unstable = new(Differences(runtimeResult, secondRuntimeResult).Select(d => d.Path));

            List<(string Path, string Message)> differences = Differences(runtimeResult, generatedResult)
                .Where(d => unstable.Contains(d.Path) == false)
                .ToList();

            if (differences.Count == 0)
                return null;

            return string.Join("; ", differences.Take(5).Select(d => $"{d.Path}: {d.Message}"));
        }

        private static (object Result, Exception Error) Run(Func<BlittableJsonReaderObject, object> read, BlittableJsonReaderObject json)
        {
            try
            {
                return (read(json), null);
            }
            catch (Exception e)
            {
                while (e is TargetInvocationException { InnerException: not null })
                    e = e.InnerException;

                return (null, e);
            }
        }

        private static string Describe(Exception e) => e == null ? "succeeded" : $"threw {e.GetType().Name}: {e.Message}";

        private static List<(string Path, string Message)> Differences(object expected, object actual)
        {
            List<(string Path, string Message)> differences = new();
            AddDifferences(expected, actual, "$", differences, new HashSet<object>(ReferenceEqualityComparer.Instance), depth: 0);
            return differences;
        }

        private static void AddDifferences(object expected, object actual, string path, List<(string, string)> differences, HashSet<object> visited, int depth)
        {
            if (expected == null || actual == null)
            {
                if (expected != null || actual != null)
                    differences.Add((path, $"expected {expected ?? "null"}, got {actual ?? "null"}"));
                return;
            }

            Type type = expected.GetType();
            if (type != actual.GetType())
            {
                differences.Add((path, $"expected type {type}, got {actual.GetType()}"));
                return;
            }

            if (expected is BlittableJsonReaderBase || expected is LazyStringValue || expected is LazyNumberValue || expected is LazyCompressedStringValue)
            {
                if (expected.ToString() != actual.ToString())
                    differences.Add((path, $"expected {expected}, got {actual}"));
                return;
            }

            if (type.IsPrimitive || type.IsEnum || expected is string || expected is decimal || expected is DateTime || expected is DateTimeOffset ||
                expected is TimeSpan || expected is Guid || expected is Size || type.Namespace == "System" && type.IsValueType)
            {
                if (expected.Equals(actual) == false)
                    differences.Add((path, $"expected {expected}, got {actual}"));
                return;
            }

            if (depth > 12 || visited.Add(expected) == false)
                return;

            if (expected is IDictionary expectedDictionary)
            {
                IDictionary actualDictionary = (IDictionary)actual;
                if (expectedDictionary.Count != actualDictionary.Count)
                {
                    differences.Add((path, $"expected {expectedDictionary.Count} entries, got {actualDictionary.Count}"));
                    return;
                }

                foreach (DictionaryEntry entry in expectedDictionary)
                {
                    if (actualDictionary.Contains(entry.Key) == false)
                    {
                        differences.Add((path, $"missing key {entry.Key}"));
                        continue;
                    }

                    AddDifferences(entry.Value, actualDictionary[entry.Key], $"{path}[{entry.Key}]", differences, visited, depth + 1);
                }

                return;
            }

            if (expected is IEnumerable expectedItems)
            {
                List<object> left = expectedItems.Cast<object>().ToList();
                List<object> right = ((IEnumerable)actual).Cast<object>().ToList();
                if (left.Count != right.Count)
                {
                    differences.Add((path, $"expected {left.Count} items, got {right.Count}"));
                    return;
                }

                for (int i = 0; i < left.Count; i++)
                    AddDifferences(left[i], right[i], $"{path}[{i}]", differences, visited, depth + 1);

                return;
            }

            foreach ((string name, Type _, Func<object, object> get) in RuntimeMembers(type))
            {
                (object expectedValue, Exception expectedError) = Get(get, expected);
                (object actualValue, Exception actualError) = Get(get, actual);

                if (expectedError != null || actualError != null)
                {
                    if (expectedError?.GetType() != actualError?.GetType())
                        differences.Add(($"{path}.{name}", $"runtime {Describe(expectedError)}, generated {Describe(actualError)}"));
                    continue;
                }

                AddDifferences(expectedValue, actualValue, $"{path}.{name}", differences, visited, depth + 1);
            }
        }

        private static (object, Exception) Get(Func<object, object> get, object instance)
        {
            try
            {
                return (get(instance), null);
            }
            catch (Exception e)
            {
                return (null, e is TargetInvocationException { InnerException: not null } ? e.InnerException : e);
            }
        }

        // The members GenerateJsonDeserializationRoutine assigns, selected the same way it selects them.
        private static IEnumerable<(string Name, Type Type, Func<object, object> Get)> RuntimeMembers(Type type)
        {
            foreach (FieldInfo field in type.GetFields(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance))
            {
                if (field.IsPublic == false && field.IsDefined(typeof(ForceJsonSerializationAttribute)) == false)
                    continue;

                if (field.IsDefined(typeof(JsonDeserializationIgnoreAttribute)))
                    continue;

                yield return (field.Name, field.FieldType, field.GetValue);
            }

            foreach (PropertyInfo property in type.GetProperties(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance))
            {
                MethodInfo getter = property.GetGetMethod(nonPublic: true);
                if (getter?.IsPublic == false && property.IsDefined(typeof(ForceJsonSerializationAttribute)) == false)
                    continue;

                if (property.CanWrite == false || property.IsDefined(typeof(JsonDeserializationIgnoreAttribute)) || property.GetIndexParameters().Length > 0)
                    continue;

                if (getter == null)
                    continue;

                yield return (property.Name, property.PropertyType, property.GetValue);
            }
        }

        // JSON with a value for every member the runtime routine assigns, so a member the generated reader misses shows up as a difference.
        private static DynamicJsonValue CreateSample(Type type, int depth, HashSet<Type> path)
        {
            DynamicJsonValue djv = new();
            if (depth > MaxSampleDepth || path.Add(type) == false)
                return djv;

            try
            {
                foreach ((string name, Type memberType, Func<object, object> _) in RuntimeMembers(type))
                {
                    if (TryCreateValue(memberType, depth, path, out object value))
                        djv[name] = value;
                }
            }
            finally
            {
                path.Remove(type);
            }

            return djv;
        }

        private static bool TryCreateValue(Type type, int depth, HashSet<Type> path, out object value)
        {
            Type underlying = Nullable.GetUnderlyingType(type) ?? type;

            if (underlying == typeof(string) || underlying == typeof(object))
                value = "value";
            else if (underlying == typeof(char))
                value = "c";
            else if (underlying == typeof(bool))
                value = true;
            else if (underlying == typeof(float) || underlying == typeof(double) || underlying == typeof(decimal))
                value = 1.5;
            else if (underlying.IsPrimitive)
                value = 7L;
            else if (underlying.IsEnum)
                value = LastEnumName(underlying);
            else if (underlying == typeof(Guid))
                value = "a2b4c6d8-0000-4000-8000-123456789abc";
            else if (underlying == typeof(DateTime))
                value = new DateTime(2024, 1, 2, 3, 4, 5, DateTimeKind.Utc);
            else if (underlying == typeof(DateTimeOffset))
                value = new DateTimeOffset(2024, 1, 2, 3, 4, 5, TimeSpan.FromHours(2));
            else if (underlying == typeof(TimeSpan))
                value = "01:02:03";
            else if (underlying == typeof(Size))
                value = 1024L;
            else if (underlying == typeof(BlittableJsonReaderObject))
                value = new DynamicJsonValue { ["Nested"] = 1L };
            else if (underlying == typeof(BlittableJsonReaderArray))
                value = new DynamicJsonArray { 1L, 2L };
            else if (underlying.IsArray)
                return TryCreateArray(underlying.GetElementType(), depth, path, out value);
            else if (underlying.IsGenericType && IsDictionary(underlying.GetGenericTypeDefinition()))
                return TryCreateDictionary(underlying.GetGenericArguments()[0], underlying.GetGenericArguments()[1], depth, path, out value);
            else if (underlying.IsGenericType && IsCollection(underlying.GetGenericTypeDefinition()))
                return TryCreateArray(underlying.GetGenericArguments()[0], depth, path, out value);
            else if (underlying.IsInterface || underlying.IsAbstract || depth >= MaxSampleDepth)
                value = null;
            else
                value = CreateSample(underlying, depth + 1, path);

            return value != null;
        }

        private static bool TryCreateArray(Type elementType, int depth, HashSet<Type> path, out object value)
        {
            value = null;
            if (TryCreateValue(elementType, depth, path, out object item) == false)
                return false;

            value = new DynamicJsonArray { item };
            return true;
        }

        private static bool TryCreateDictionary(Type keyType, Type valueType, int depth, HashSet<Type> path, out object value)
        {
            value = null;

            // ToDictionary cannot read a dictionary of dictionaries other than of string and double arrays
            if (valueType.IsGenericType && valueType.GetGenericTypeDefinition() == typeof(Dictionary<,>) &&
                valueType != typeof(Dictionary<string, string[]>) && valueType != typeof(Dictionary<string, double[]>))
                return false;

            if (TryCreateValue(valueType, depth, path, out object item) == false)
                return false;

            string key = keyType.IsEnum ? LastEnumName(keyType) : keyType == typeof(string) ? "Key" : "1";
            value = new DynamicJsonValue { [key] = item };
            return true;
        }

        private static string LastEnumName(Type enumType)
        {
            string[] names = Enum.GetNames(enumType);
            return names.Length == 0 ? "0" : names[^1];
        }

        private static bool IsDictionary(Type definition) => definition == typeof(Dictionary<,>) || definition == typeof(IDictionary<,>);

        private static bool IsCollection(Type definition) => definition == typeof(List<>) || definition == typeof(IReadOnlyList<>) || definition == typeof(HashSet<>);
    }
}

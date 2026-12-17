using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using Raven.Client.Documents.Operations.TimeSeries;
using Raven.Client.Documents.Queries.TimeSeries;
using Raven.Client.Documents.Session.TimeSeries;
using Raven.Client.Json.Serialization;
using Raven.Server.Json;
using Raven.Server.Rachis;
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
    /// <see cref="RuntimeJsonDeserializationRoutine"/> builds at runtime, so every one of them is compared with that routine.
    /// </summary>
    public class GeneratedJsonDeserializerTests(ITestOutputHelper output) : NoDisposalNeeded(output)
    {
        private const int MaxSampleDepth = 4;

        private static readonly Type[] DeserializationClasses =
        [
            typeof(JsonDeserializationClient),
            typeof(JsonDeserializationServer),
            typeof(JsonDeserializationCluster),
            typeof(JsonDeserializationRachis)
        ];

        private static readonly MethodInfo GenerateRoutine = typeof(RuntimeJsonDeserializationRoutine)
            .GetMethod(nameof(RuntimeJsonDeserializationRoutine.GenerateJsonDeserializationRoutine), BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic);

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

        private static (string Name, Type Type, Func<BlittableJsonReaderObject, object> Read) Reader(MethodInfo method)
        {
            string name = $"{method.DeclaringType.Name}.{method.Name}";
            if (method.ReturnType != typeof(void))
                return (name, method.ReturnType, json => method.Invoke(null, [json]));

            // A fill method sets the members of an object its caller created, and leaves PostDeserialization to the caller.
            Type type = method.GetParameters()[1].ParameterType;
            return (name, type, json =>
            {
                object target = Activator.CreateInstance(type, nonPublic: true);
                method.Invoke(null, [json, target]);
                (target as IPostJsonDeserialization)?.PostDeserialization();
                return target;
            });
        }

        // Typed time series are read by methods written on top of the fill methods, for the user's own values class.
        private static IEnumerable<(string Name, Type Type, Func<BlittableJsonReaderObject, object> Read)> TimeSeriesReaders()
        {
            yield return Entry<TimeSeriesEntry>();
            yield return Entry<TimeSeriesEntry<SampleValues>>();
            yield return Entry<TimeSeriesRollupEntry<SampleValues>>();
            yield return Entry<TimeSeriesRangeAggregation>();
            yield return Entry<TimeSeriesRangeAggregation<SampleValues>>();
            yield return Range<TimeSeriesEntry>();
            yield return Range<TimeSeriesEntry<SampleValues>>();
            yield return Range<TimeSeriesRollupEntry<SampleValues>>();

            static (string, Type, Func<BlittableJsonReaderObject, object>) Entry<T>() where T : ITimeSeriesQueryStreamEntry =>
                ($"{nameof(JsonDeserializationClient.ReadTimeSeriesEntry)}<{typeof(T).Name}>", typeof(T), json => JsonDeserializationClient.ReadTimeSeriesEntry<T>(json));

            static (string, Type, Func<BlittableJsonReaderObject, object>) Range<T>() where T : TimeSeriesEntry =>
                ($"{nameof(JsonDeserializationClient.ReadTimeSeriesRangeResult)}<{typeof(T).Name}>", typeof(TimeSeriesRangeResult<T>), json => JsonDeserializationClient.ReadTimeSeriesRangeResult<T>(json));
        }

        // One value, so the one-element arrays of the samples map to it whether or not the entry is a rollup.
        private sealed class SampleValues
        {
            [TimeSeriesValue(0)]
            public double Value;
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
        public void Cluster_commands_are_registered_under_the_names_of_their_types()
        {
            // The readers are [JsonDeserializer] methods of JsonDeserializationCluster, so the tests above already compare them with the runtime routines.
            foreach ((string name, Func<BlittableJsonReaderObject, CommandBase> read) in JsonDeserializationCluster.Commands)
                Assert.Equal(name, read.Method.ReturnType.Name);
        }

        private void AssertAllMatchRuntime(bool sample)
        {
            List<MethodInfo> methods = DeserializationClasses.SelectMany(GetDeserializerMethods).ToList();
            Assert.All(DeserializationClasses, type => Assert.Contains(methods, m => m.DeclaringType == type));

            using (JsonOperationContext context = JsonOperationContext.ShortTermSingleUse())
            {
                List<string> failures = new();

                foreach ((string name, Type type, Func<BlittableJsonReaderObject, object> read) in methods.Select(Reader).Concat(TimeSeriesReaders()))
                {
                    DynamicJsonValue djv = sample ? CreateSample(type, 0, new HashSet<Type>()) : new DynamicJsonValue();

                    using (BlittableJsonReaderObject json = context.ReadObject(djv, name))
                    {
                        string failure = Compare(type, read, json);
                        if (failure != null)
                            failures.Add($"{name}: {failure}");
                    }
                }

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
        // The values depend on the member name and differ from the defaults, so a value read into the wrong member shows up too.
        private static DynamicJsonValue CreateSample(Type type, int depth, HashSet<Type> path)
        {
            DynamicJsonValue djv = new();
            if (depth > MaxSampleDepth || path.Add(type) == false)
                return djv;

            try
            {
                foreach ((string name, Type memberType, Func<object, object> _) in RuntimeMembers(type))
                {
                    if (TryCreateValue(memberType, name, depth, path, out object value))
                        djv[name] = value;
                }
            }
            finally
            {
                path.Remove(type);
            }

            return djv;
        }

        private static bool TryCreateValue(Type type, string name, int depth, HashSet<Type> path, out object value)
        {
            Type underlying = Nullable.GetUnderlyingType(type) ?? type;
            int seed = Seed(name);

            if (underlying == typeof(string) || underlying == typeof(object))
                value = name;
            else if (underlying == typeof(char))
                value = name.Substring(0, 1);
            else if (underlying == typeof(bool))
                value = true;
            else if (underlying == typeof(float) || underlying == typeof(double) || underlying == typeof(decimal))
                value = seed + 0.5;
            else if (underlying.IsPrimitive)
                value = (long)seed;
            else if (underlying.IsEnum)
                value = EnumName(underlying, seed);
            else if (underlying == typeof(Guid))
                value = new Guid(seed, 0, 0x4000, 0x80, 0, 0, 0, 0, 0, 0, 0).ToString();
            else if (underlying == typeof(DateTime))
                value = new DateTime(2024, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddMinutes(seed);
            else if (underlying == typeof(DateTimeOffset))
                value = new DateTimeOffset(2024, 1, 1, 0, 0, 0, TimeSpan.FromHours(2)).AddMinutes(seed);
            else if (underlying == typeof(TimeSpan))
                value = TimeSpan.FromSeconds(seed).ToString("c");
            else if (underlying == typeof(Size))
                value = seed * 1024L;
            else if (underlying == typeof(BlittableJsonReaderObject))
                value = new DynamicJsonValue { [name] = (long)seed };
            else if (underlying == typeof(BlittableJsonReaderArray))
                value = new DynamicJsonArray { (long)seed };
            else if (underlying.IsArray)
                return TryCreateArray(underlying.GetElementType(), name, depth, path, out value);
            else if (underlying.IsGenericType && IsDictionary(underlying.GetGenericTypeDefinition()))
                return TryCreateDictionary(underlying.GetGenericArguments()[0], underlying.GetGenericArguments()[1], name, depth, path, out value);
            else if (underlying.IsGenericType && IsCollection(underlying.GetGenericTypeDefinition()))
                return TryCreateArray(underlying.GetGenericArguments()[0], name, depth, path, out value);
            else if (underlying.IsInterface || underlying.IsAbstract || depth >= MaxSampleDepth)
                value = null;
            else
                value = CreateSample(underlying, depth + 1, path);

            return value != null;
        }

        private static bool TryCreateArray(Type elementType, string name, int depth, HashSet<Type> path, out object value)
        {
            value = null;
            if (TryCreateValue(elementType, name, depth, path, out object item) == false)
                return false;

            value = new DynamicJsonArray { item };
            return true;
        }

        private static bool TryCreateDictionary(Type keyType, Type valueType, string name, int depth, HashSet<Type> path, out object value)
        {
            value = null;

            // ToDictionary cannot read a dictionary of dictionaries other than of string and double arrays
            if (valueType.IsGenericType && valueType.GetGenericTypeDefinition() == typeof(Dictionary<,>) &&
                valueType != typeof(Dictionary<string, string[]>) && valueType != typeof(Dictionary<string, double[]>))
                return false;

            if (TryCreateValue(valueType, name, depth, path, out object item) == false)
                return false;

            int seed = Seed(name);
            string key = keyType.IsEnum ? EnumName(keyType, seed) : keyType == typeof(string) ? name : seed.ToString();
            value = new DynamicJsonValue { [key] = item };
            return true;
        }

        // 1 to 100: never a default value, and it fits every numeric type, sbyte included.
        private static int Seed(string name)
        {
            int hash = 17;
            foreach (char c in name)
                hash = unchecked(hash * 31 + c);

            return (hash & int.MaxValue) % 100 + 1;
        }

        // A name whose value is not zero, so it differs from the default.
        private static string EnumName(Type enumType, int seed)
        {
            string[] names = Enum.GetNames(enumType);
            string[] nonZero = names.Where(n => Enum.Parse(enumType, n).Equals(Activator.CreateInstance(enumType)) == false).ToArray();
            string[] candidates = nonZero.Length > 0 ? nonZero : names;
            return candidates.Length == 0 ? "0" : candidates[seed % candidates.Length];
        }

        private static bool IsDictionary(Type definition) => definition == typeof(Dictionary<,>) || definition == typeof(IDictionary<,>);

        private static bool IsCollection(Type definition) => definition == typeof(List<>) || definition == typeof(IReadOnlyList<>) || definition == typeof(HashSet<>);
    }
}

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
using Raven.Server.Smuggler.Documents.Data;
using Raven.Server.ServerWide.Commands;
using Sparrow;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Blittable
{
    /// <summary>
    /// Roslyn does not import private members of other assemblies, so Raven.SourceGenerators cannot see a private setter of a
    /// type from another assembly and skips its member without an error. Every reader is given JSON with a value for each member
    /// that reflection says it sets, and each of those members must come out set, nested objects included.
    /// </summary>
    public class GeneratedJsonDeserializerTests(ITestOutputHelper output) : NoDisposalNeeded(output)
    {
        private const int MaxSampleDepth = 4;

        // Getters that compute a new value instead of returning the one set.
        private static readonly HashSet<(Type, string)> ComputedMembers =
        [
            (typeof(LegacyIndexDefinition), nameof(LegacyIndexDefinition.Suggestions))
        ];

        private static readonly Type[] DeserializationClasses =
        [
            typeof(JsonDeserializationClient),
            typeof(JsonDeserializationServer),
            typeof(JsonDeserializationCluster),
            typeof(JsonDeserializationRachis)
        ];

        [RavenFact(RavenTestCategory.Core)]
        public void Generated_deserializers_set_every_member_reflection_sees()
        {
            List<MethodInfo> methods = DeserializationClasses.SelectMany(GetDeserializerMethods).ToList();
            Assert.All(DeserializationClasses, type => Assert.Contains(methods, m => m.DeclaringType == type));

            using (JsonOperationContext context = JsonOperationContext.ShortTermSingleUse())
            {
                List<string> failures = new();

                foreach ((string name, Type type, Func<BlittableJsonReaderObject, object> read) in methods.Select(Reader).Concat(TimeSeriesReaders()))
                {
                    using (BlittableJsonReaderObject json = context.ReadObject(CreateSample(type, 0, new HashSet<Type>()), name))
                    {
                        object result;
                        try
                        {
                            result = read(json);
                        }
                        catch (Exception e)
                        {
                            while (e is TargetInvocationException { InnerException: not null })
                                e = e.InnerException;

                            failures.Add($"{name}: threw {e.GetType().Name}: {e.Message}");
                            continue;
                        }

                        AddUnsetMembers(result, json, $"{name}: $", failures);
                    }
                }

                Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
            }
        }

        [RavenFact(RavenTestCategory.Core)]
        public void Cluster_commands_are_registered_under_the_names_of_their_types()
        {
            // The readers are [BlittableJsonDeserializer] methods of JsonDeserializationCluster, so the test above already checks them.
            foreach ((string name, Func<BlittableJsonReaderObject, CommandBase> read) in JsonDeserializationCluster.Commands)
                Assert.Equal(name, read.Method.ReturnType.Name);
        }

        private static IEnumerable<MethodInfo> GetDeserializerMethods(Type type)
        {
            foreach (MethodInfo method in type.GetMethods(BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.DeclaredOnly))
            {
                if (method.IsDefined(typeof(BlittableJsonDeserializerAttribute)))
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
            // Fill methods are overloads, so the name says which type is filled.
            Type type = method.GetParameters()[1].ParameterType;
            return ($"{name}({type.Name})", type, json =>
            {
                object target = Construct(type);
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

        // Every member the sample has a value for must differ from what a newly constructed object holds. Members holding
        // objects are followed into the sample, through the first item of a collection or dictionary.
        private static void AddUnsetMembers(object result, BlittableJsonReaderObject sample, string path, List<string> failures)
        {
            Type type = result.GetType();
            if (result is BlittableJsonReaderBase || ReadsItself(type))
                return;

            object fresh = Construct(type);
            foreach ((string name, Type memberType, Func<object, object> get) in Members(type))
            {
                if (sample.TryGetMember(name, out object expected) == false || ReadsItself(memberType) || ComputedMembers.Contains((type, name)))
                    continue;

                (object actual, Exception error) = Get(get, result);
                if (error != null)
                {
                    failures.Add($"{path}.{name}: the getter threw {error.GetType().Name}: {error.Message}");
                    continue;
                }

                (object initial, _) = Get(get, fresh);
                if (IsSet(actual, initial) == false)
                {
                    failures.Add($"{path}.{name}: not read, it holds {actual ?? "null"}");
                    continue;
                }

                if (Nested(actual, expected) is ({ } item, { } itemSample))
                    AddUnsetMembers(item, itemSample, $"{path}.{name}", failures);
            }
        }

        // These read the JSON their own way, so a sample built from their members does not fit them.
        private static bool ReadsItself(Type type)
        {
            type = Nullable.GetUnderlyingType(type) ?? type;
            return typeof(IFillFromBlittableJson).IsAssignableFrom(type) || type.IsDefined(typeof(CreateFromBlittableJsonAttribute), inherit: false);
        }

        private static bool IsSet(object actual, object initial)
        {
            if (actual == null)
                return false;

            if (actual is string || actual.GetType().IsValueType)
                return actual.Equals(initial) == false;

            // A collection the constructor creates is filled by the reader, or replaced by one with the sample's item.
            if (actual is IEnumerable items && actual is not BlittableJsonReaderBase)
                return ReferenceEquals(actual, initial) == false && Count(items) != (initial is IEnumerable initialItems ? Count(initialItems) : -1);

            return true;

            static int Count(IEnumerable enumerable) => enumerable.Cast<object>().Count();
        }

        private static (object Item, BlittableJsonReaderObject Sample) Nested(object actual, object expected)
        {
            if (actual is BlittableJsonReaderBase or string || actual.GetType().IsValueType)
                return default;

            if (actual is IDictionary dictionary && expected is BlittableJsonReaderObject dictionarySample && dictionarySample.Count > 0 && dictionary.Count > 0)
                return (dictionary.Values.Cast<object>().First(), dictionarySample[dictionarySample.GetPropertyNames()[0]] as BlittableJsonReaderObject);

            if (actual is IEnumerable items && expected is BlittableJsonReaderArray itemsSample && itemsSample.Length > 0)
                return (items.Cast<object>().FirstOrDefault(), itemsSample[0] as BlittableJsonReaderObject);

            if (actual is not IEnumerable && expected is BlittableJsonReaderObject objectSample)
                return (actual, objectSample);

            return default;
        }

        private static object Construct(Type type)
        {
            try
            {
                return Activator.CreateInstance(type, nonPublic: true);
            }
            catch (MissingMethodException)
            {
                return null;
            }
        }

        private static (object Value, Exception Error) Get(Func<object, object> get, object instance)
        {
            if (instance == null)
                return (null, null);

            try
            {
                return (get(instance), null);
            }
            catch (Exception e)
            {
                return (null, e is TargetInvocationException { InnerException: not null } ? e.InnerException : e);
            }
        }

        // The members a reader sets: public fields and fields marked [ForceJsonSerialization], properties with a setter whose getter
        // is public or that are marked [ForceJsonSerialization], leaving out those marked [JsonDeserializationIgnore].
        private static IEnumerable<(string Name, Type Type, Func<object, object> Get)> Members(Type type)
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

        // JSON with a value for every member a reader sets. The values are derived from the member's name and differ from what
        // the constructor sets, or a member the reader skips would look read.
        private static DynamicJsonValue CreateSample(Type type, int depth, HashSet<Type> path)
        {
            DynamicJsonValue djv = new();
            if (depth > MaxSampleDepth || path.Add(type) == false)
                return djv;

            try
            {
                object fresh = Construct(type);
                foreach ((string name, Type memberType, Func<object, object> get) in Members(type))
                {
                    if (TryCreateValue(memberType, name, depth, path, out object value) && AvoidInitial(value, Get(get, fresh).Value, memberType, name) is { } sampleValue)
                        djv[name] = sampleValue;
                }
            }
            finally
            {
                path.Remove(type);
            }

            return djv;
        }

        private static object AvoidInitial(object value, object initial, Type type, string name)
        {
            if (initial == null)
                return value;

            if (value is true && initial is true)
                return false;

            // An enum with a single name has no other value to give, so the member is left out of the sample.
            Type underlying = Nullable.GetUnderlyingType(type) ?? type;
            if (underlying.IsEnum && value is string enumName && initial.ToString() == enumName)
            {
                string other = EnumName(underlying, Seed(name) + 1);
                return other == enumName ? null : other;
            }

            return value;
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

            // ToDictionaryOfEnumKeys parses enum keys. The other helpers convert keys with Convert.ChangeType, which cannot make
            // an enum or a class from a string.
            bool readableKey = keyType == typeof(string) || (keyType.IsEnum ? valueType == typeof(string) : typeof(IConvertible).IsAssignableFrom(keyType));
            if (readableKey == false)
                return false;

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

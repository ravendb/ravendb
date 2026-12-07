using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using Raven.Client.Documents.Operations.ConnectionStrings;
using Raven.Client.Documents.Operations.ETL.Queue;
using Raven.Client.Json.Serialization;
using Sparrow;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Tests.Infrastructure;
using Xunit;

namespace FastTests.Client
{
    public class GeneratedJsonDeserializerTests : NoDisposalNeeded
    {
        private const int MaxDepth = 4;

        public GeneratedJsonDeserializerTests(ITestOutputHelper output) : base(output)
        {
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void ClientDeserializersMatchTheRuntimeBuilderForPopulatedJson()
        {
            AssertAllMatch(type => (DynamicJsonValue)SampleValue(type, type.Name, 0));
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void ClientDeserializersMatchTheRuntimeBuilderForEmptyJson()
        {
            AssertAllMatch(_ => new DynamicJsonValue());
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void StringDictionariesKeepTheirKeysAndAttributeComparer()
        {
            using (var context = JsonOperationContext.ShortTermSingleUse())
            {
                var json = context.ReadObject(new DynamicJsonValue
                {
                    [nameof(GetConnectionStringsResult.QueueConnectionStrings)] = new DynamicJsonValue
                    {
                        ["kafka"] = new DynamicJsonValue
                        {
                            [nameof(QueueConnectionString.Name)] = "kafka",
                            [nameof(QueueConnectionString.BrokerType)] = nameof(QueueBrokerType.Kafka),
                            [nameof(QueueConnectionString.KafkaConnectionSettings)] = new DynamicJsonValue
                            {
                                [nameof(KafkaConnectionSettings.BootstrapServers)] = "localhost:9092",
                                [nameof(KafkaConnectionSettings.ConnectionOptions)] = new DynamicJsonValue { ["Client.Id"] = "aot" }
                            }
                        }
                    }
                }, "connection-strings");

                var result = JsonDeserializationClient.GetConnectionStringsResult(json);

                var connectionStrings = result.QueueConnectionStrings;
                Assert.Equal(StringComparer.Ordinal, connectionStrings.Comparer);
                Assert.False(connectionStrings.ContainsKey("KAFKA"));

                var options = connectionStrings["kafka"].KafkaConnectionSettings.ConnectionOptions;
                Assert.Equal(StringComparer.OrdinalIgnoreCase, options.Comparer);
                Assert.Equal("aot", options["CLIENT.ID"]);
            }
        }

        [RavenFact(RavenTestCategory.ClientApi)]
        public void RuntimeBuilderReadsDictionariesOfDictionaries()
        {
            using (var context = JsonOperationContext.ShortTermSingleUse())
            {
                var json = context.ReadObject(new DynamicJsonValue
                {
                    [nameof(NestedDictionaries.Map)] = new DynamicJsonValue
                    {
                        ["outer"] = new DynamicJsonValue
                        {
                            ["inner"] = new DynamicJsonValue { [nameof(NestedValue.Name)] = "a" }
                        }
                    }
                }, "nested-dictionaries");

                var builder = typeof(JsonDeserializationBase).GetMethod("GenerateJsonDeserializationRoutine", BindingFlags.Static | BindingFlags.NonPublic | BindingFlags.Public);
                var deserialize = (Func<BlittableJsonReaderObject, NestedDictionaries>)builder.MakeGenericMethod(typeof(NestedDictionaries)).Invoke(null, null);

                var result = deserialize(json);

                Assert.Equal("a", result.Map["outer"]["inner"].Name);
            }
        }

        private class NestedDictionaries
        {
            public Dictionary<string, Dictionary<string, NestedValue>> Map { get; set; }
        }

        private class NestedValue
        {
            public string Name { get; set; }
        }

        private static void AssertAllMatch(Func<Type, DynamicJsonValue> createJson)
        {
            var failures = new List<string>();
            var generatedCount = 0;
            var builder = typeof(JsonDeserializationBase).GetMethod("GenerateJsonDeserializationRoutine", BindingFlags.Static | BindingFlags.NonPublic | BindingFlags.Public);

            using (var context = JsonOperationContext.ShortTermSingleUse())
            {
                foreach (var property in typeof(JsonDeserializationClient).GetProperties(BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic))
                {
                    if (property.PropertyType.IsGenericType == false || property.PropertyType.GetGenericTypeDefinition() != typeof(Func<,>))
                        continue;

                    var type = property.PropertyType.GenericTypeArguments[1];
                    var json = context.ReadObject(createJson(type), property.Name);

                    var generated = (Delegate)property.GetValue(null);
                    var runtime = (Delegate)builder.MakeGenericMethod(type).Invoke(null, null);

                    if (generated.Method.DeclaringType == typeof(JsonDeserializationClient))
                        generatedCount++;

                    var expected = Invoke(runtime, json);
                    var actual = Invoke(generated, json);

                    if (expected.Error != null || actual.Error != null)
                    {
                        if (expected.Error?.GetType() != actual.Error?.GetType())
                            failures.Add($"{property.Name}: runtime threw {expected.Error?.GetType().Name ?? "nothing"}, generated threw {actual.Error?.GetType().Name ?? "nothing"} ({actual.Error?.Message ?? expected.Error?.Message})");
                        continue;
                    }

                    Compare(expected.Value, actual.Value, property.Name, failures, 0);
                }
            }

            Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
            Assert.True(generatedCount > 0, "No generated deserializer was compared");
        }

        private static (object Value, Exception Error) Invoke(Delegate deserializer, BlittableJsonReaderObject json)
        {
            try
            {
                return (deserializer.DynamicInvoke(json), null);
            }
            catch (TargetInvocationException e)
            {
                return (null, e.InnerException);
            }
        }

        private static void Compare(object expected, object actual, string path, List<string> failures, int depth)
        {
            if (expected == null || actual == null)
            {
                if (expected != null || actual != null)
                    failures.Add($"{path}: expected {Describe(expected)}, got {Describe(actual)}");
                return;
            }

            if (expected.GetType() != actual.GetType())
            {
                failures.Add($"{path}: expected type {expected.GetType().Name}, got {actual.GetType().Name}");
                return;
            }

            var type = expected.GetType();
            if (type.IsPrimitive || type.IsEnum || expected is string or decimal or DateTime or DateTimeOffset or Guid or TimeSpan or Size)
            {
                if (Equals(expected, actual) == false)
                    failures.Add($"{path}: expected {Describe(expected)}, got {Describe(actual)}");
                return;
            }

            if (expected is BlittableJsonReaderObject or BlittableJsonReaderArray or LazyStringValue or LazyNumberValue)
            {
                if (expected.ToString() != actual.ToString())
                    failures.Add($"{path}: expected {expected}, got {actual}");
                return;
            }

            if (depth > MaxDepth * 3)
                return;

            if (expected is IDictionary expectedDictionary)
            {
                var actualDictionary = (IDictionary)actual;
                if (expectedDictionary.Count != actualDictionary.Count)
                {
                    failures.Add($"{path}: expected {expectedDictionary.Count} entries, got {actualDictionary.Count}");
                    return;
                }

                foreach (DictionaryEntry entry in expectedDictionary)
                {
                    if (actualDictionary.Contains(entry.Key) == false)
                    {
                        failures.Add($"{path}: missing key {entry.Key}");
                        continue;
                    }

                    Compare(entry.Value, actualDictionary[entry.Key], $"{path}[{entry.Key}]", failures, depth + 1);
                }

                return;
            }

            if (expected is IEnumerable expectedItems)
            {
                var left = expectedItems.Cast<object>().ToList();
                var right = ((IEnumerable)actual).Cast<object>().ToList();
                if (left.Count != right.Count)
                {
                    failures.Add($"{path}: expected {left.Count} items, got {right.Count}");
                    return;
                }

                for (var i = 0; i < left.Count; i++)
                    Compare(left[i], right[i], $"{path}[{i}]", failures, depth + 1);

                return;
            }

            foreach (var member in DeserializedMembers(type))
            {
                switch (member)
                {
                    case FieldInfo field:
                        Compare(field.GetValue(expected), field.GetValue(actual), $"{path}.{field.Name}", failures, depth + 1);
                        break;
                    case PropertyInfo { CanRead: true } property:
                        var expectedValue = Read(property, expected);
                        var actualValue = Read(property, actual);
                        if (expectedValue.Error != null || actualValue.Error != null)
                        {
                            if (expectedValue.Error?.GetType() != actualValue.Error?.GetType())
                                failures.Add($"{path}.{property.Name}: getter threw {expectedValue.Error?.GetType().Name ?? "nothing"} vs {actualValue.Error?.GetType().Name ?? "nothing"}");
                            break;
                        }

                        Compare(expectedValue.Value, actualValue.Value, $"{path}.{property.Name}", failures, depth + 1);
                        break;
                }
            }
        }

        private static (object Value, Exception Error) Read(PropertyInfo property, object target)
        {
            try
            {
                return (property.GetValue(target), null);
            }
            catch (TargetInvocationException e)
            {
                return (null, e.InnerException);
            }
        }

        private static string Describe(object value) => value == null ? "null" : $"'{value}' ({value.GetType().Name})";

        private static object SampleValue(Type type, string seed, int depth)
        {
            var underlying = Nullable.GetUnderlyingType(type) ?? type;

            if (underlying == typeof(string))
                return seed + "-value";
            if (underlying == typeof(char))
                return "c";
            if (underlying == typeof(bool))
                return true;
            if (underlying == typeof(double) || underlying == typeof(float) || underlying == typeof(decimal))
                return 1.5;
            if (underlying.IsEnum)
            {
                var values = Enum.GetValues(underlying);
                return values.Length == 0 ? null : values.GetValue(values.Length - 1)!.ToString();
            }
            if (underlying == typeof(Guid))
                return "3f2504e0-4f89-11d3-9a0c-0305e82c3301";
            if (underlying == typeof(DateTime))
                return "2026-01-02T03:04:05.0000000Z";
            if (underlying == typeof(DateTimeOffset))
                return "2026-01-02T03:04:05.0000000+00:00";
            if (underlying == typeof(TimeSpan))
                return "01:02:03";
            if (underlying == typeof(Size))
                return 1024L;
            if (underlying == typeof(BlittableJsonReaderObject))
                return new DynamicJsonValue { ["Nested"] = seed };
            if (underlying == typeof(BlittableJsonReaderArray))
                return new DynamicJsonArray { 1L, 2L };
            if (underlying == typeof(object))
                return 7L;
            if (underlying.IsPrimitive)
                return 42L;

            if (depth > MaxDepth)
                return null;

            if (underlying.IsGenericType && (underlying.GetGenericTypeDefinition() == typeof(Dictionary<,>) || underlying.GetGenericTypeDefinition() == typeof(IDictionary<,>)))
            {
                var keyType = underlying.GenericTypeArguments[0];
                var key = keyType == typeof(string) ? "key1" : keyType.IsEnum ? SampleValue(keyType, seed, depth)?.ToString() : "1";
                return key == null ? new DynamicJsonValue() : new DynamicJsonValue { [key] = SampleValue(underlying.GenericTypeArguments[1], seed + "Value", depth + 1) };
            }

            var element = underlying.IsArray
                ? underlying.GetElementType()
                : underlying.IsGenericType && underlying.GetGenericTypeDefinition() is var definition &&
                  (definition == typeof(List<>) || definition == typeof(IReadOnlyList<>) || definition == typeof(HashSet<>))
                    ? underlying.GenericTypeArguments[0]
                    : null;

            if (element != null)
                return new DynamicJsonArray { SampleValue(element, seed + "0", depth + 1), SampleValue(element, seed + "1", depth + 1) };

            var json = new DynamicJsonValue();
            foreach (var member in DeserializedMembers(underlying))
                json[member.Name] = SampleValue(member is FieldInfo field ? field.FieldType : ((PropertyInfo)member).PropertyType, member.Name, depth + 1);
            return json;
        }

        private static IEnumerable<MemberInfo> DeserializedMembers(Type type)
        {
            foreach (var field in type.GetFields(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance))
            {
                if (field.IsPublic == false && field.IsDefined(typeof(ForceJsonSerializationAttribute)) == false)
                    continue;
                if (field.IsDefined(typeof(JsonDeserializationIgnoreAttribute)))
                    continue;
                yield return field;
            }

            foreach (var property in type.GetProperties(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance))
            {
                if (property.GetGetMethod(true)?.IsPublic == false && property.IsDefined(typeof(ForceJsonSerializationAttribute)) == false)
                    continue;
                if (property.CanWrite == false || property.IsDefined(typeof(JsonDeserializationIgnoreAttribute)) || property.GetIndexParameters().Length > 0)
                    continue;
                yield return property;
            }
        }
    }
}

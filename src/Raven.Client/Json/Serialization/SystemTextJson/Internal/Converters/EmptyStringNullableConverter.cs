using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization;
using Raven.Client.Documents.DataArchival;
using Raven.Client.Documents.Indexes;
using Raven.Client.Documents.Operations.AI;
using Raven.Client.Documents.Operations.Backups;
using Raven.Client.Documents.Smuggler;
using Raven.Client.Http;
using Sparrow.Backups;

namespace Raven.Client.Json.Serialization.SystemTextJson.Internal.Converters
{
    internal sealed class EmptyStringNullableConverter : JsonConverterFactory
    {
        public static readonly EmptyStringNullableConverter Instance = new();

        private static readonly Dictionary<Type, Func<JsonConverter, JsonConverter>> KnownConverters = new()
        {
            [typeof(bool)] = static inner => new Inner<bool>(inner),
            [typeof(Guid)] = static inner => new Inner<Guid>(inner),
            [typeof(TimeSpan)] = static inner => new Inner<TimeSpan>(inner),
            [typeof(ArchivedDataProcessingBehavior)] = static inner => new Inner<ArchivedDataProcessingBehavior>(inner),
            [typeof(AutoFieldIndexing)] = static inner => new Inner<AutoFieldIndexing>(inner),
            [typeof(FieldIndexing)] = static inner => new Inner<FieldIndexing>(inner),
            [typeof(FieldStorage)] = static inner => new Inner<FieldStorage>(inner),
            [typeof(FieldTermVector)] = static inner => new Inner<FieldTermVector>(inner),
            [typeof(IndexDeploymentMode)] = static inner => new Inner<IndexDeploymentMode>(inner),
            [typeof(IndexLockMode)] = static inner => new Inner<IndexLockMode>(inner),
            [typeof(IndexPriority)] = static inner => new Inner<IndexPriority>(inner),
            [typeof(IndexState)] = static inner => new Inner<IndexState>(inner),
            [typeof(GoogleAIVersion)] = static inner => new Inner<GoogleAIVersion>(inner),
            [typeof(OpenAiChatApiType)] = static inner => new Inner<OpenAiChatApiType>(inner),
            [typeof(VertexAIVersion)] = static inner => new Inner<VertexAIVersion>(inner),
            [typeof(S3StorageClass)] = static inner => new Inner<S3StorageClass>(inner),
            [typeof(ExportCompressionAlgorithm)] = static inner => new Inner<ExportCompressionAlgorithm>(inner),
            [typeof(LoadBalanceBehavior)] = static inner => new Inner<LoadBalanceBehavior>(inner),
            [typeof(ReadBalanceBehavior)] = static inner => new Inner<ReadBalanceBehavior>(inner),
            [typeof(SnapshotBackupCompressionAlgorithm)] = static inner => new Inner<SnapshotBackupCompressionAlgorithm>(inner)
        };

        private static readonly ConcurrentDictionary<Type, bool> CreatableWithoutDynamicCode = new();

        private EmptyStringNullableConverter()
        {
        }

        internal static IEnumerable<Type> KnownUnderlyingTypes => KnownConverters.Keys;

        public override bool CanConvert(Type typeToConvert)
        {
            Type underlying = Nullable.GetUnderlyingType(typeToConvert);
            if (underlying == null || (underlying.IsEnum || underlying == typeof(bool) || underlying == typeof(Guid) || underlying == typeof(TimeSpan)) == false)
                return false;

            return SystemTextJsonSerializationConventions.IsDynamicCodeSupported ||
                   KnownConverters.ContainsKey(underlying) ||
                   CreatableWithoutDynamicCode.GetOrAdd(underlying, static t => TryCreate(t, inner: null) != null);
        }

        public override JsonConverter CreateConverter(Type typeToConvert, JsonSerializerOptions options)
        {
            Type underlying = Nullable.GetUnderlyingType(typeToConvert);
            JsonConverter inner = options.GetConverter(underlying);

            return KnownConverters.TryGetValue(underlying, out Func<JsonConverter, JsonConverter> create)
                ? create(inner)
                : (JsonConverter)Activator.CreateInstance(typeof(Inner<>).MakeGenericType(underlying), [inner]);
        }

        private static JsonConverter TryCreate(Type underlying, JsonConverter inner)
        {
            try
            {
                return (JsonConverter)Activator.CreateInstance(typeof(Inner<>).MakeGenericType(underlying), [inner]);
            }
            catch (Exception e) when (e is NotSupportedException or MissingMethodException)
            {
                return null;
            }
        }

        private sealed class Inner<T>(JsonConverter inner) : JsonConverter<T?>
            where T : struct
        {
            private readonly JsonConverter<T> _inner = (JsonConverter<T>)inner;

            public override T? Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
            {
                if (reader.TokenType == JsonTokenType.String && reader.HasValueSequence == false && reader.ValueSpan.IsEmpty)
                    return null;

                return _inner.Read(ref reader, typeof(T), options);
            }

            public override void Write(Utf8JsonWriter writer, T? value, JsonSerializerOptions options)
            {
                if (value == null)
                    writer.WriteNullValue();
                else
                    _inner.Write(writer, value.Value, options);
            }

            public override T? ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options)
            {
                return _inner.ReadAsPropertyName(ref reader, typeof(T), options);
            }

            public override void WriteAsPropertyName(Utf8JsonWriter writer, T? value, JsonSerializerOptions options)
            {
                _inner.WriteAsPropertyName(writer, value.Value, options);
            }
        }
    }
}

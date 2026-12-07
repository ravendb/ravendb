using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Dynamic;
using System.Globalization;
using System.IO;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Raven.Client.Documents.Conventions;
using Raven.Client.Documents.Session;
using Raven.Client.Documents.Subscriptions;
using Raven.Client.Json.Serialization.SystemTextJson.Internal;
using Raven.Client.Json.Serialization.SystemTextJson.Internal.Converters;
using Sparrow;
using Sparrow.Extensions;
using Sparrow.Json;

namespace Raven.Client.Json.Serialization.SystemTextJson
{
    public class SystemTextJsonSerializationConventions : ISerializationConventions, IJsonPropertyNameResolver, IEntityStreamWriter, IMemberDeserializer
    {
        internal static readonly JsonWriterOptions WriterOptions = new() { Encoder = SupplementaryPlaneJavaScriptEncoder.Instance };

        internal static readonly JsonWriterOptions MetadataWriterOptions = new() { Encoder = SupplementaryPlaneJavaScriptEncoder.Instance, SkipValidation = true };

        private readonly BlittableJsonConverter _defaultConverter;
        private readonly ConcurrentDictionary<Type, JsonPropertyMap> _jsonProperties = new();
        private readonly ConcurrentDictionary<Type, MissingPropertiesShape> _missingPropertiesShapes = new();
        private readonly ConcurrentDictionary<Type, bool> _missingFromSourceGenerationContext = new();
        private Action<JsonSerializerOptions> _customizeJsonSerializerOptions;
        private Func<Type, BlittableJsonReaderObject, object> _deserializeEntityFromBlittable;
        private bool _ignoreByRefMembers;
        private bool _ignoreUnsafeMembers;
        private bool _unboundedReadDepth;
        private JsonSerializerContext _sourceGenerationContext;
        private readonly JsonSerializerOptions[] _options = new JsonSerializerOptions[3];

        public DocumentConventions Conventions { get; private set; }

        public SystemTextJsonSerializationConventions()
        {
            _defaultConverter = new BlittableJsonConverter(this);
            _ignoreByRefMembers = false;
            _ignoreUnsafeMembers = false;
            CustomizeJsonSerializerOptions = _ => { };
        }

        /// <summary>
        ///     Register an action to customize the JsonSerializerOptions used by the DocumentStore.
        /// </summary>
        public Action<JsonSerializerOptions> CustomizeJsonSerializerOptions
        {
            get => _customizeJsonSerializerOptions;
            set
            {
                Conventions?.AssertNotFrozen();
                _customizeJsonSerializerOptions = value;
            }
        }

        public Func<Type, BlittableJsonReaderObject, object> DeserializeEntityFromBlittable
        {
            get => _deserializeEntityFromBlittable;
            set
            {
                Conventions?.AssertNotFrozen();
                _deserializeEntityFromBlittable = value;
            }
        }

        public bool IgnoreByRefMembers
        {
            get => _ignoreByRefMembers;
            set
            {
                Conventions?.AssertNotFrozen();
                _ignoreByRefMembers = value;
            }
        }

        public bool IgnoreUnsafeMembers
        {
            get => _ignoreUnsafeMembers;
            set
            {
                Conventions?.AssertNotFrozen();
                _ignoreUnsafeMembers = value;
            }
        }

        /// <summary>
        ///     Set a source-generated <see cref="JsonSerializerContext"/>
        ///     to avoid runtime reflection. Types included in the context use compile-time
        ///     generated metadata; types not in the context fall back to reflection when dynamic code
        ///     is available. Under NativeAOT, entity and projection types must be in the context.
        /// </summary>
        public JsonSerializerContext SourceGenerationContext
        {
            get => _sourceGenerationContext;
            set
            {
                Conventions?.AssertNotFrozen();
                _sourceGenerationContext = value;
            }
        }

        internal bool UseClientSourceGenerationContext { get; set; } = true;

        internal static bool IsDynamicCodeSupported =>
#if NETSTANDARD2_0
            true;
#else
            RuntimeFeature.IsDynamicCodeSupported;
#endif

        internal bool IsMissingFromSourceGenerationContext(Type type)
        {
            return _missingFromSourceGenerationContext.TryGetValue(type, out bool missing)
                ? missing
                : _missingFromSourceGenerationContext.GetOrAdd(type, IsMissingFromSourceGenerationContextUncached);
        }

        private bool IsMissingFromSourceGenerationContextUncached(Type type)
        {
            if (type == typeof(object))
                return false;

            if (_sourceGenerationContext?.GetTypeInfo(type) != null)
                return false;

            if (UseClientSourceGenerationContext
                    ? RavenClientJsonContext.Default.GetTypeInfo(type) != null
                    : type.Assembly == typeof(SystemTextJsonSerializationConventions).Assembly)
                return false;

            try
            {
                return Options.GetTypeInfo(type).Kind == JsonTypeInfoKind.Object;
            }
            catch (NotSupportedException)
            {
                return true;
            }
        }

        internal void ThrowIfMissingFromSourceGenerationContext(Type type)
        {
            if (IsDynamicCodeSupported == false && IsMissingFromSourceGenerationContext(type))
                throw CreateMissingFromSourceGenerationContextException(type, innerException: null);
        }

        internal static InvalidOperationException CreateMissingFromSourceGenerationContextException(Type type, Exception innerException)
        {
            if (IsAnonymousType(type))
            {
                return new InvalidOperationException(
                    $"Anonymous type '{type.FullName}' cannot be serialized when dynamic code is unavailable (NativeAOT), " +
                    $"because anonymous types cannot be added to a {nameof(JsonSerializerContext)}. " +
                    $"Project into a named class instead, add [JsonSerializable(typeof(YourClass))] to a {nameof(JsonSerializerContext)} and set it as " +
                    $"{nameof(SystemTextJsonSerializationConventions)}.{nameof(SourceGenerationContext)}.",
                    innerException);
            }

            return new InvalidOperationException(
                $"Type '{type.FullName}' needs source-generated metadata when dynamic code is unavailable (NativeAOT). " +
                $"Add [JsonSerializable(typeof({type.Name}))] to a {nameof(JsonSerializerContext)} and set it as " +
                $"{nameof(SystemTextJsonSerializationConventions)}.{nameof(SourceGenerationContext)}.",
                innerException);
        }

        private static bool IsAnonymousType(Type type)
        {
            string name = type.Name;
            return name.StartsWith("<>f__AnonymousType", StringComparison.Ordinal) || name.StartsWith("VB$AnonymousType", StringComparison.Ordinal);
        }

        internal bool UnboundedReadDepth
        {
            get => _unboundedReadDepth;
            set
            {
                Conventions?.AssertNotFrozen();
                _unboundedReadDepth = value;
            }
        }

        internal JsonReaderOptions GetReaderOptions(JsonSerializerOptions options)
        {
            return new JsonReaderOptions
            {
                AllowTrailingCommas = options.AllowTrailingCommas,
                CommentHandling = options.ReadCommentHandling,
                MaxDepth = _unboundedReadDepth ? int.MaxValue : options.MaxDepth
            };
        }

        internal object Deserialize(ReadOnlySpan<byte> utf8Json, Type type, JsonSerializerOptions options)
        {
            if (_unboundedReadDepth == false)
                return JsonSerializer.Deserialize(utf8Json, type, options);

            var reader = new Utf8JsonReader(utf8Json, GetReaderOptions(options));
            return JsonSerializer.Deserialize(ref reader, type, options);
        }

        internal T DeserializeMember<T>(BlittableJsonReaderObject json, string propertyName)
        {
            ThrowIfMissingFromSourceGenerationContext(typeof(T));

            using (var blittableReader = new SystemTextJsonBlittableReader())
            {
                blittableReader.Initialize(json);
                var options = Options;
                var reader = new Utf8JsonReader(blittableReader.GetUtf8Json(), GetReaderOptions(options));
                reader.Read();

                while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
                {
                    var found = reader.ValueTextEquals(propertyName);
                    reader.Read();
                    if (found)
                        return JsonSerializer.Deserialize<T>(ref reader, options);

                    reader.Skip();
                }

                return default;
            }
        }

        internal T Deserialize<T>(ReadOnlySpan<byte> utf8Json, JsonSerializerOptions options)
        {
            if (_unboundedReadDepth == false)
                return JsonSerializer.Deserialize<T>(utf8Json, options);

            var reader = new Utf8JsonReader(utf8Json, GetReaderOptions(options));
            return JsonSerializer.Deserialize<T>(ref reader, options);
        }

        internal JsonSerializerOptions Options => GetOptions(TypeNameHandling.Auto);

        private JsonSerializerOptions GetOptions(TypeNameHandling typeNameHandling)
        {
            JsonSerializerOptions options = _options[(int)typeNameHandling];
            if (options != null)
                return options;

            options = CreateJsonSerializerOptions(typeNameHandling);
            _options[(int)typeNameHandling] = options;
            return options;
        }

        void ISerializationConventions.Initialize(DocumentConventions conventions)
        {
            Conventions = conventions ?? throw new ArgumentNullException(nameof(conventions));

            if (_deserializeEntityFromBlittable == null)
                _deserializeEntityFromBlittable = new SystemTextJsonBlittableEntitySerializer(this).EntityFromJsonStream;
        }

        IBlittableJsonConverter ISerializationConventions.DefaultConverter => _defaultConverter;

        public ISubscriptionsBlittableJsonConverter CreateConverter<T>(SubscriptionBatch<T> batch)
        {
            return new SubscriptionBlittableJsonConverter(this);
        }

        ISessionBlittableJsonConverter ISerializationConventions.CreateConverter(InMemoryDocumentSessionOperations session)
        {
            return new SessionBlittableJsonConverter(session);
        }

        IJsonSerializer ISerializationConventions.CreateDeserializer(CreateDeserializerOptions options)
        {
            TypeNameHandling typeNameHandling = options?.TypeNameHandling ?? TypeNameHandling.Auto;
            return new SystemTextJsonJsonSerializer(GetOptions(typeNameHandling), this, typeNameHandling);
        }

        IJsonSerializer ISerializationConventions.CreateSerializer(CreateSerializerOptions options)
        {
            TypeNameHandling typeNameHandling = options?.TypeNameHandling ?? TypeNameHandling.Auto;
            return new SystemTextJsonJsonSerializer(GetOptions(typeNameHandling), this, typeNameHandling);
        }

        IJsonWriter ISerializationConventions.CreateWriter(JsonOperationContext context)
        {
            return new SystemTextJsonBlittableWriter(context);
        }

        object ISerializationConventions.DeserializeEntityFromBlittable(Type type, BlittableJsonReaderObject json)
        {
            return DeserializeEntityFromBlittable(type, json);
        }

        T ISerializationConventions.DeserializeEntityFromBlittable<T>(BlittableJsonReaderObject json)
        {
            return (T)DeserializeEntityFromBlittable(typeof(T), json);
        }

        string IJsonPropertyNameResolver.GetJsonPropertyName(MemberInfo member)
        {
            return JsonPropertyNameResolver.GetSystemTextJsonPropertyName(member);
        }

        internal JsonPropertyMap GetJsonProperties(Type type)
        {
            return _jsonProperties.TryGetValue(type, out JsonPropertyMap properties)
                ? properties
                : _jsonProperties.GetOrAdd(type, t => new JsonPropertyMap(RavenJsonTypeInfoResolver.GetObjectTypeInfo(Options, t), Options.PropertyNameCaseInsensitive));
        }

        internal MissingPropertiesShape GetMissingPropertiesShape(Type type)
        {
            return _missingPropertiesShapes.TryGetValue(type, out MissingPropertiesShape shape)
                ? shape
                : _missingPropertiesShapes.GetOrAdd(type, t => new MissingPropertiesShape(RavenJsonTypeInfoResolver.GetObjectTypeInfo(Options, t), GetJsonProperties(t)));
        }

        private JsonSerializerOptions CreateJsonSerializerOptions(TypeNameHandling typeNameHandling)
        {
            IJsonTypeInfoResolver sourceGenerated = UseClientSourceGenerationContext
                ? _sourceGenerationContext != null ? JsonTypeInfoResolver.Combine(_sourceGenerationContext, RavenClientJsonContext.Default) : RavenClientJsonContext.Default
                : _sourceGenerationContext;

            var options = new JsonSerializerOptions
            {
                TypeInfoResolver = new RavenJsonTypeInfoResolver(this, typeNameHandling, sourceGenerated),
                NumberHandling = JsonNumberHandling.AllowReadingFromString,
                Encoder = SupplementaryPlaneJavaScriptEncoder.Instance,
                IncludeFields = true,
                PropertyNameCaseInsensitive = true,
                DefaultIgnoreCondition = JsonIgnoreCondition.Never
            };

            CustomizeJsonSerializerOptions(options);
            InitializeConverters(options, typeNameHandling);

            if (options.PropertyNamingPolicy != null && Conventions?.PropertyNameConverter == null)
                ThrowPropertyNamingPolicyNotSupported();

            return options;
        }

        [MethodImpl(MethodImplOptions.NoInlining)]
        private static void ThrowPropertyNamingPolicyNotSupported() =>
            throw new NotSupportedException(
                $"{nameof(JsonSerializerOptions)}.{nameof(JsonSerializerOptions.PropertyNamingPolicy)} renames document fields, while queries, indexes and patches address them by member name. " +
                $"Set {nameof(DocumentConventions)}.{nameof(DocumentConventions.PropertyNameConverter)} instead, which RavenDB applies to both.");

        bool IMemberDeserializer.TryDeserializeMember<T>(BlittableJsonReaderObject json, string propertyName, out T value)
        {
            if (IsDynamicCodeSupported)
            {
                value = default;
                return false;
            }

            value = DeserializeMember<T>(json, propertyName);
            return true;
        }

        bool IEntityStreamWriter.TryWriteEntityToStream(Stream stream, object entity, IMetadataDictionary metadata, IJsonSerializer serializer, JsonOperationContext context)
        {
            if (entity is IDynamicMetaObjectProvider || serializer is not SystemTextJsonJsonSerializer stjSerializer)
                return false;

            Type type = entity.GetType();
            bool hasIdentityProperty = Conventions.GetIdentityProperty(type) != null;

            using (RavenJsonTypeInfoResolver.EnterRoot(entity, removeIdentityProperty: true, hasIdentityProperty))
            using (ContextMemoryBufferWriter buffer = stjSerializer.SerializeToBuffer(entity, type, metadata, documentInfo: null, context))
            {
                if (hasIdentityProperty && RavenJsonTypeInfoResolver.RemovedIdentityProperty == false)
                    return false;

                stream.Write(buffer.WrittenSpan);
            }

            return true;
        }

        internal static void WriteMetadata(Utf8JsonWriter writer, IEnumerable<KeyValuePair<string, object>> metadata)
        {
            var sink = new Utf8JsonMetadataValueSink(writer);
            MetadataValueWriter.WriteDictionary(ref sink, metadata);
        }

        private void InitializeConverters(JsonSerializerOptions options, TypeNameHandling typeNameHandling)
        {
            if (Conventions == null || Conventions.SaveEnumsAsIntegers == false)
                options.Converters.Add(EnumMemberStringEnumConverter.Instance);
            else
                options.Converters.Add(IntegerEnumConverter.Instance);

            foreach (JsonConverter converter in IntegralNumberConverters.All)
                options.Converters.Add(converter);

            options.Converters.Add(EmptyStringNullableConverter.Instance);
            options.Converters.Add(CharConverter.Instance);
            options.Converters.Add(StringConverter.Instance);
            options.Converters.Add(BooleanConverter.Instance);

            options.Converters.Add(FloatingPointConverters.Double);
            options.Converters.Add(FloatingPointConverters.Single);
            options.Converters.Add(FloatingPointConverters.Decimal);
            options.Converters.Add(DateTimeISO8601Converter.Instance);
            options.Converters.Add(GuidConverter.Instance);
            options.Converters.Add(VersionConverter.Instance);
            options.Converters.Add(UIntPtrConverter.Instance);
            options.Converters.Add(new ParametersConverter(() => GetOptions(TypeNameHandling.None)));
            options.Converters.Add(LinqEnumerableConverter.Instance);
            options.Converters.Add(MetadataDictionaryConverter.Instance);
            options.Converters.Add(SizeConverter.Instance);
#if FEATURE_DATEONLY_TIMEONLY_SUPPORT
            options.Converters.Add(DateOnlyConverter.Instance);
            options.Converters.Add(TimeOnlyConverter.Instance);
#endif
            options.Converters.Add(VectorConverter.Instance);
            options.Converters.Add(new EnumerableConstructorConverter(typeNameHandling));
            options.Converters.Add(JsonDynamicConverters.Value);
            options.Converters.Add(BigIntegerConverter.Instance);
            options.Converters.Add(StringContractConverterFactory.Instance);
            options.Converters.Add(new ObjectConverter(typeNameHandling));
        }
    }
}

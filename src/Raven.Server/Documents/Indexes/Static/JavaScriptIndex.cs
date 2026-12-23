using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using System.Text;
using Acornima;
using Acornima.Ast;
using Jint;
using Jint.Native;
using Jint.Native.Function;
using Jint.Native.Object;
using Jint.Runtime;
using Jint.Runtime.Descriptors;
using Jint.Runtime.Interop;
using Raven.Client;
using Raven.Client.Documents.Indexes;
using Raven.Client.Exceptions.Documents.Compilation;
using Raven.Client.Exceptions.Documents.Indexes;
using Raven.Server.Config;
using Raven.Server.Documents.AI.Embeddings;
using Raven.Server.Documents.Indexes.Configuration;
using Raven.Server.Documents.Indexes.Static.Counters;
using Raven.Server.Documents.Indexes.Static.JavaScript;
using Raven.Server.Documents.Indexes.Static.TimeSeries;
using Raven.Server.Documents.Patch;
using Raven.Server.Extensions;
using Raven.Server.ServerWide;
using Sparrow.Server;

namespace Raven.Server.Documents.Indexes.Static
{
    public sealed class JavaScriptIndex : AbstractJavaScriptIndex
    {
        public const string NoTracking = "noTracking";

        public const string Load = "load";
        public const string LoadVectorMethodName = "loadVector";
        public const string CreateVectorMethodName = "createVector";

        public const string CmpXchg = "cmpxchg";

        public JavaScriptIndex(IndexDefinition definition, RavenConfiguration configuration, long indexVersion)
            : base(definition, configuration, modifyMappingFunctions: null, GetMapCode(), indexVersion)
        {
        }

        private static string GetMapCode()
        {
            return @"
function map(name, lambda) {
    var map = {
        collection: name,
        method: lambda,
        moreArgs: Array.prototype.slice.call(arguments, 2)
    };
    globalDefinition.maps.push(map);
}";
        }

        protected override void OnInitializeEngine(Engine engine)
        {
            engine.SetClrFunc("getMetadata", MetadataFor); // for backward-compatibility only
            engine.SetClrFunc("metadataFor", MetadataFor);
            engine.SetClrFunc("attachmentsFor", AttachmentsFor);
            engine.SetClrFunc("timeSeriesNamesFor", TimeSeriesNamesFor);
            engine.SetClrFunc("counterNamesFor", CounterNamesFor);
            engine.SetClrFunc("loadAttachment", LoadAttachment);
            engine.SetClrFunc("loadAttachments", LoadAttachments);
            engine.SetClrFunc("id", GetDocumentId);
            
            var schemaValidatorObject = new JsObject(engine);
            schemaValidatorObject.SetClfFunc("getErrorsFor", GetErrorsFor);
            engine.SetValue("schema", schemaValidatorObject);
        }

        protected override void ProcessMaps(ObjectInstance definitions, JintPreventResolvingTasksReferenceResolver resolver, List<string> mapList, List<MapMetadata> mapReferencedCollections, out Dictionary<string, Dictionary<string, List<JavaScriptMapOperation>>> collectionFunctions)
        {
            var mapsArray = definitions.GetOwnProperty(MapsProperty).Value;
            if (mapsArray.IsNull() || mapsArray.IsUndefined() || mapsArray.IsArray() == false)
                ThrowIndexCreationException($"doesn't contain any map function or '{GlobalDefinitions}.{Maps}' was modified in the script");

            var maps = mapsArray.AsArray();
            if (maps.Length == 0)
                ThrowIndexCreationException($"doesn't contain any map functions or '{GlobalDefinitions}.{Maps}' was modified in the script");

            collectionFunctions = new Dictionary<string, Dictionary<string, List<JavaScriptMapOperation>>>();
            for (int i = 0; i < maps.Length; i++)
            {
                var mapObj = maps[i];
                if (mapObj.IsObject() == false)
                    ThrowIndexCreationException($"map function #{i} is not a valid object");
                var map = mapObj.AsObject();
                if (map.HasProperty(CollectionProperty) == false)
                    ThrowIndexCreationException($"map function #{i} is missing a collection name");
                var mapCollectionStr = map.Get(CollectionProperty);
                if (mapCollectionStr.IsString() == false)
                    ThrowIndexCreationException($"map function #{i} collection name isn't a string");
                var mapCollection = mapCollectionStr.AsString();

                if (collectionFunctions.TryGetValue(mapCollection, out var subCollectionFunctions) == false)
                    collectionFunctions[mapCollection] = subCollectionFunctions = new Dictionary<string, List<JavaScriptMapOperation>>();

                if (subCollectionFunctions.TryGetValue(mapCollection, out var list) == false)
                    subCollectionFunctions[mapCollection] = list = new List<JavaScriptMapOperation>();

                if (map.HasProperty(MethodProperty) == false)
                    ThrowIndexCreationException($"map function #{i} is missing its {MethodProperty} property");
                var funcInstance = map.Get(MethodProperty).As<Function>();
                if (funcInstance == null)
                    ThrowIndexCreationException($"map function #{i} {MethodProperty} property isn't a 'FunctionInstance'");
                var operation = new JavaScriptMapOperation(_engine, resolver)
                {
                    MapFunc = funcInstance,
                    IndexName = Definition.Name,
                    MapString = mapList[i]
                };
                if (map.HasOwnProperty(MoreArgsProperty))
                {
                    var moreArgsObj = map.Get(MoreArgsProperty);
                    if (moreArgsObj.IsArray())
                    {
                        var array = moreArgsObj.AsArray();
                        if (array.Length > 0)
                        {
                            operation.MoreArguments = array;
                        }
                    }
                }

                operation.Analyze(_engine);

                var referencedCollections = mapReferencedCollections[i].ReferencedCollections;
                
                if (mapReferencedCollections[i].HasLoadVector && mapReferencedCollections[i].LoadVectorIsUsingDefaultCollection)
                    referencedCollections.Add(new(EmbeddingsHelper.GetEmbeddingDocumentCollectionName(mapCollection)));

                if (referencedCollections.Count > 0)
                {
                    if (ReferencedCollections.TryGetValue(mapCollection, out var collectionNames) == false)
                    {
                        collectionNames = new HashSet<CollectionName>();
                        ReferencedCollections.Add(mapCollection, collectionNames);
                    }

                    collectionNames.UnionWith(referencedCollections);
                }

                if (mapReferencedCollections[i].HasCompareExchangeReferences)
                    CollectionsWithCompareExchangeReferences.Add(mapCollection);
                
                list.Add(operation);
            }
        }

        private JsValue GetDocumentId(JsValue self, JsValue[] args)
        {
            var scope = CurrentIndexingScope.Current;
            scope.RegisterJavaScriptUtils(_javaScriptUtils);

            return _javaScriptUtils.GetDocumentId(self, args);
        }

        private JsValue AttachmentsFor(JsValue self, JsValue[] args)
        {
            var scope = CurrentIndexingScope.Current;
            scope.RegisterJavaScriptUtils(_javaScriptUtils);

            return _javaScriptUtils.AttachmentsFor(self, args);
        }

        private JsValue MetadataFor(JsValue self, JsValue[] args)
        {
            var scope = CurrentIndexingScope.Current;
            scope.RegisterJavaScriptUtils(_javaScriptUtils);

            return _javaScriptUtils.GetMetadata(self, args);
        }

        private JsValue TimeSeriesNamesFor(JsValue self, JsValue[] args)
        {
            var scope = CurrentIndexingScope.Current;
            scope.RegisterJavaScriptUtils(_javaScriptUtils);

            return _javaScriptUtils.GetTimeSeriesNamesFor(self, args);
        }

        private JsValue CounterNamesFor(JsValue self, JsValue[] args)
        {
            var scope = CurrentIndexingScope.Current;
            scope.RegisterJavaScriptUtils(_javaScriptUtils);

            return _javaScriptUtils.GetCounterNamesFor(self, args);
        }

        private JsValue LoadAttachment(JsValue self, JsValue[] args)
        {
            var scope = CurrentIndexingScope.Current;
            scope.RegisterJavaScriptUtils(_javaScriptUtils);

            return _javaScriptUtils.LoadAttachment(self, args);
        }

        private JsValue LoadAttachments(JsValue self, JsValue[] args)
        {
            var scope = CurrentIndexingScope.Current;
            scope.RegisterJavaScriptUtils(_javaScriptUtils);

            return _javaScriptUtils.LoadAttachments(self, args);
        }
        
        private JsValue GetErrorsFor(JsValue self, JsValue[] args)
        {
            var scope = CurrentIndexingScope.Current;
            scope.RegisterJavaScriptUtils(_javaScriptUtils);
            
            return _javaScriptUtils.GetErrorsFor(self, args);
        }
    }

    public abstract class AbstractJavaScriptIndex : AbstractStaticIndexBase
    {
        protected const string GlobalDefinitions = "globalDefinition";
        protected const string CollectionProperty = "collection";
        protected const string MethodProperty = "method";
        protected const string MoreArgsProperty = "moreArgs";

        protected const string MapsProperty = "maps";

        private const string ReduceProperty = "reduce";
        private const string AggregateByProperty = "aggregateBy";
        private const string KeyProperty = "key";

        protected AbstractJavaScriptIndex(IndexDefinition definition, RavenConfiguration configuration, Action<List<string>> modifyMappingFunctions, string mapCode, long indexVersion)
        {
            Definition = definition;

            var indexConfiguration = new SingleIndexConfiguration(definition.Configuration, configuration);

            // we create the Jint instance directly instead of using SingleRun
            // because the index is single threaded and long lived
            var resolver = new JintPreventResolvingTasksReferenceResolver();
            _engine = new Engine(options =>
            {
                options.LimitRecursion(64)
                    .SetReferencesResolver(resolver)
                    .MaxStatements(indexConfiguration.MaxStepsForScript)
                    .Strict(configuration.Patching.StrictMode)
                    .AddObjectConverter(new JintGuidConverter())
                    .AddObjectConverter(new JintStringConverter())
                    .AddObjectConverter(new JintEnumConverter())
                    .AddObjectConverter(new JintDateTimeConverter())
                    .AddObjectConverter(new JintTimeSpanConverter())
                    .LocalTimeZone(TimeZoneInfo.Utc)
                    .Host.StringCompilationAllowed = indexConfiguration.AllowStringCompilation;
            });

            using (_engine.DisableMaxStatements())
            {
                var maps = GetMappingFunctions(modifyMappingFunctions);

                var mapReferencedCollections = InitializeEngine(definition, maps, mapCode);
                if (mapReferencedCollections.Any(x => x.HasDynamicLoadVectorPath))
                {
                    _isLoadVectorPathConstantByField = new Dictionary<string, bool>();
                    foreach (var (fieldName, isConstant) in mapReferencedCollections.SelectMany(x => x.IsLoadVectorPathConstantByField))
                        SetLoadVectorPathConstant(fieldName, isConstant);
                }

                var definitions = GetDefinitions();

                ProcessMaps(definitions, resolver, maps, mapReferencedCollections, out var collectionFunctions);
                AssertVectorFieldForMapReduceIndexes(mapReferencedCollections);

                _mapOperations = collectionFunctions.SelectMany(x => x.Value).SelectMany(x => x.Value).ToList();

                ProcessReduce(definition, definitions, resolver, indexVersion);

                ProcessFields(definition, collectionFunctions);
                
                HasDynamicFields |= maps.Concat(definition.AdditionalSources?.Values ?? Enumerable.Empty<string>())
                    .Append(definition.Reduce)
                    .Any(CallsCreateField);
            }

            _javaScriptUtils = new JavaScriptUtils(null, _engine);
        }

        private void AssertVectorFieldForMapReduceIndexes(List<MapMetadata> mapReferencedCollections)
        {
            if (Definition.Type.IsMapReduce() == false 
                || mapReferencedCollections.Any(x => x.HasLoadVector || x.HasCreateVector) == false)
                return;
            
            ThrowIndexCreationException($"Vector fields are not supported for map-reduces indexes.");
        }
        
        private List<string> GetMappingFunctions(Action<List<string>> modifyMappingFunctions)
        {
            if (Definition.Maps == null || Definition.Maps.Count == 0)
                ThrowIndexCreationException("does not contain any mapping functions to process.");

            var mappingFunctions = Definition.Maps.ToList();
            ;
            modifyMappingFunctions?.Invoke(mappingFunctions);

            return mappingFunctions;
        }

        internal static AbstractJavaScriptIndex Create(IndexDefinition definition, RavenConfiguration configuration, long indexVersion)
        {
            switch (definition.SourceType)
            {
                case IndexSourceType.Documents:
                    return new JavaScriptIndex(definition, configuration, indexVersion);

                case IndexSourceType.TimeSeries:
                    return new TimeSeriesJavaScriptIndex(definition, configuration, indexVersion);

                case IndexSourceType.Counters:
                    return new CountersJavaScriptIndex(definition, configuration, indexVersion);

                default:
                    throw new NotSupportedException($"Not supported source type '{definition.SourceType}'.");
            }
        }

        private void ProcessFields(IndexDefinition definition, Dictionary<string, Dictionary<string, List<JavaScriptMapOperation>>> collectionFunctions)
        {
            var fields = new HashSet<string>();
            HasDynamicFields = false;
            foreach (var (collection, vals) in collectionFunctions)
            {
                foreach (var (subCollection, val) in vals)
                {
                    //TODO: Validation of matches fields between group by / collections / etc
                    foreach (var operation in val)
                    {
                        AddMapInternal(collection, subCollection, (IndexingFunc)operation.IndexingFunction);

                        HasDynamicFields |= operation.HasDynamicReturns;
                        HasBoostedFields |= operation.HasBoostedFields;
                        HasVectorFields |= operation.HasVectorFields;

                        fields.UnionWith(operation.Fields);
                        foreach (var (k, v) in operation.FieldOptions)
                        {
                            Definition.Fields.Add(k, v);
                        }
                    }
                }
            }

            if (definition.Fields != null)
            {
                foreach (var item in definition.Fields)
                {
                    if (string.Equals(item.Key, Constants.Documents.Indexing.Fields.AllFields))
                        continue;

                    fields.Add(item.Key);
                }
            }

            OutputFields = fields.ToArray();
        }

        internal void ValidateFieldsOfMapAndReduceFunctions()
        {
            if (ReduceOperation == null)
                return;

            JavaScriptMapOperation baseline = null;

            foreach (var operation in _mapOperations)
            {
                if (operation.HasDynamicReturns || operation.Fields.Count == 0)
                    continue;

                if (baseline == null)
                {
                    baseline = operation;
                    continue;
                }

                if (baseline.Fields.SetEquals(operation.Fields) == false)
                    ThrowFieldsMismatch(baseline.MapString, baseline.Fields, operation.MapString, operation.Fields);
            }

            if (baseline == null)
                return;

            foreach (var reduceFields in ReduceOperation.GetStaticallyKnownOutputFields())
            {
                if (baseline.Fields.IsSubsetOf(reduceFields) == false)
                    ThrowReduceMissingFields(baseline.MapString, baseline.Fields, ReduceOperation.ReduceString, reduceFields);
            }

            foreach (var groupByField in GroupByFields)
            {
                if (baseline.Fields.Contains(groupByField.Name) == false)
                    ThrowIndexCreationException($"is grouping by field '{groupByField.Name}' which is not returned by its map functions. Map fields: {string.Join(", ", baseline.Fields)}");
            }
        }

        [DoesNotReturn]
        private void ThrowFieldsMismatch(string baselineFunction, HashSet<string> baselineFields, string nonMatchingFunction, ICollection<string> nonMatchingFields)
        {
            ThrowIndexCreationException($"""
                                         must return identical fields in all its Map functions.
                                         Baseline function: {baselineFunction}
                                         Non matching function: {nonMatchingFunction}

                                         Common fields: {string.Join(", ", baselineFields.Intersect(nonMatchingFields))}
                                         Missing fields: {string.Join(", ", baselineFields.Except(nonMatchingFields))}
                                         Additional fields: {string.Join(", ", nonMatchingFields.Except(baselineFields))}
                                         """);
        }

        [DoesNotReturn]
        private void ThrowReduceMissingFields(string mapFunction, HashSet<string> mapFields, string reduceFunction, ICollection<string> reduceFields)
        {
            ThrowIndexCreationException($"""
                                         must return all fields of its Map functions in the Reduce function.
                                         Map function: {mapFunction}
                                         Reduce function: {reduceFunction}

                                         Missing fields: {string.Join(", ", mapFields.Except(reduceFields))}
                                         """);
        }

        private void ProcessReduce(IndexDefinition definition, ObjectInstance definitions, JintPreventResolvingTasksReferenceResolver resolver, long indexVersion)
        {
            var reduceObj = definitions.GetOwnProperty(ReduceProperty)?.Value;
            if (reduceObj != null && reduceObj.IsObject())
            {
                var reduceAsObj = reduceObj.AsObject();
                var groupByKey = reduceAsObj.GetOwnProperty(KeyProperty).Value.As<ScriptFunction>();
                var reduce = reduceAsObj.GetOwnProperty(AggregateByProperty).Value.As<ScriptFunction>();
                ReduceOperation = new JavaScriptReduceOperation(reduce, groupByKey, _engine, resolver, indexVersion) { ReduceString = definition.Reduce };
                GroupByFields = ReduceOperation.GetReduceFieldsNames();
                Reduce = ReduceOperation.IndexingFunction;
            }
        }

        protected abstract void ProcessMaps(ObjectInstance definitions, JintPreventResolvingTasksReferenceResolver resolver, List<string> mapList, List<MapMetadata> mapReferencedCollections, out Dictionary<string, Dictionary<string, List<JavaScriptMapOperation>>> collectionFunctions);

        private ObjectInstance GetDefinitions()
        {
            var definitionsObj = _engine.GetValue(GlobalDefinitions);

            if (definitionsObj.IsNull() || definitionsObj.IsUndefined() || definitionsObj.IsObject() == false)
                ThrowIndexCreationException($"is missing its '{GlobalDefinitions}' global variable, are you modifying it in your script?");

            var definitions = definitionsObj.AsObject();
            if (definitions.HasProperty(MapsProperty) == false)
                ThrowIndexCreationException("is missing its 'globalDefinition.maps' property, are you modifying it in your script?");

            return definitions;
        }

        private static readonly ParserOptions DefaultParserOptions = new() { Tolerant = true };

        private static bool CallsCreateField(string code) =>
            string.IsNullOrEmpty(code) == false &&
            new Parser(DefaultParserOptions).ParseScript(code).DescendantNodes().Any(n => n is CallExpression { Callee: Identifier { Name: "createField" }, Arguments.Count: 3 });

        private MapMetadata ExecuteCodeAndCollectReferencedCollections(string code, string additionalSources)
        {
            _engine.ExecuteWithReset(code);

            
            var javascriptParser = new Parser(DefaultParserOptions);
            var program = javascriptParser.ParseScript(code);

            var loadVisitor = new AcornimaReferencedCollectionVisitor();
            if (string.IsNullOrEmpty(additionalSources) == false)
                loadVisitor.Visit(javascriptParser.ParseScript(additionalSources));

            loadVisitor.Visit(program);
            return new MapMetadata
            {
                ReferencedCollections = loadVisitor.ReferencedCollection,
                HasCompareExchangeReferences = loadVisitor.HasCompareExchangeReferences,
                HasLoadVector = loadVisitor.HasLoadVector,
                LoadVectorIsUsingDefaultCollection = loadVisitor.LoadVectorIsUsingDefaultCollection,
                HasDynamicLoadVectorPath = loadVisitor.HasDynamicLoadVectorPath,
                IsLoadVectorPathConstantByField = loadVisitor.IsLoadVectorPathConstantByField,
                HasCreateVector = loadVisitor.HasCreateVector,
            };
        }

        protected abstract void OnInitializeEngine(Engine engine);

        private List<MapMetadata> InitializeEngine(IndexDefinition definition, List<string> maps, string mapCode)
        {
            OnInitializeEngine(_engine);

            var loadFunc = new ClrFunction(_engine, JavaScriptIndex.Load, LoadDocument);

            ObjectInstance noTrackingObject = new JsObject(_engine);
            noTrackingObject.FastSetProperty(JavaScriptIndex.Load, new PropertyDescriptor(loadFunc, false, false, false));
            _engine.SetValue(JavaScriptIndex.NoTracking, noTrackingObject);

            _engine.SetValue(JavaScriptIndex.Load, loadFunc);
            _engine.SetClrFunc(JavaScriptIndex.CmpXchg, LoadCompareExchangeValue);
            _engine.SetClrFunc("tryConvertToNumber", TryConvertToNumber);
            _engine.SetClrFunc("recurse", Recurse);

            _engine.ExecuteWithReset(Code);
            _engine.ExecuteWithReset(mapCode);

            var sb = new StringBuilder();
            if (definition.AdditionalSources != null)
            {
                foreach (var script in definition.AdditionalSources.Values)
                {
                    _engine.ExecuteWithReset(script);

                    sb.Append(Environment.NewLine);
                    sb.AppendLine(script);
                }
            }

            var mapReferencedCollections = new List<MapMetadata>();
            var additionalSources = sb.ToString();
            for (var i = 0; i < maps.Count; i++)
            {
                try
                {
                    var result = ExecuteCodeAndCollectReferencedCollections(maps[i], additionalSources);
                    mapReferencedCollections.Add(result);
                }
                catch (Exception e)
                {
                    IndexCompilationException.ThrowFor(Definition.Name,
                        $"{e.Message} The map was compiled as JavaScript because it does not start with 'from', 'docs', 'timeSeries' or 'counters'; a C# map must start its enumeration from one of these sources.",
                        e, nameof(IndexDefinition.Maps), definition.Maps.ElementAt(i));
                }
            }

            if (definition.Reduce != null)
            {
                try
                {
                    _engine.ExecuteWithReset(definition.Reduce);
                }
                catch (Exception e)
                {
                    IndexCompilationException.ThrowFor(Definition.Name, e.Message, e, nameof(IndexDefinition.Reduce), definition.Reduce);
                }
            }

            return mapReferencedCollections;
        }

        [DoesNotReturn]
        protected void ThrowIndexCreationException(string message)
        {
            throw new IndexCreationException($"JavaScript index {Definition.Name} {message}");
        }

        private JsValue Recurse(JsValue self, JsValue[] args)
        {
            if (args.Length != 2)
            {
                throw new ArgumentException("The recurse(item, func) method expects two arguments, but got: " + args.Length);
            }

            var item = args[0];
            var func = args[1] as ScriptFunction;

            if (func == null)
                throw new ArgumentException("The second argument in recurse(item, func) must be an arrow function.");

            return new RecursiveJsFunction(_engine, item, func).Execute();
        }

        private JsValue TryConvertToNumber(JsValue self, JsValue[] args)
        {
            if (args.Length != 1)
            {
                throw new ArgumentException("The tryConvertToNumber(value) method expects one argument, but got: " + args.Length);
            }

            var value = args[0];

            if (value.IsNull() || value.IsUndefined())
                return DynamicJsNull.ImplicitNull;

            if (value.IsNumber())
                return value;

            if (value.IsString())
            {
                var valueAsString = value.AsString();
                if (double.TryParse(valueAsString, out var valueAsDbl))
                    return valueAsDbl;
            }

            return DynamicJsNull.ImplicitNull;
        }

        private JsValue LoadDocument(JsValue self, JsValue[] args)
        {
            if (args.Length != 2)
            {
                throw new ArgumentException("The load(id, collection) method expects two arguments, but got: " + args.Length);
            }

            if (args[0].IsNull() || args[0].IsUndefined())
                return DynamicJsNull.ImplicitNull;

            if (args[0].IsString() == false ||
                args[1].IsString() == false)
            {
                throw new ArgumentException($"The load(id, collection) method expects two string arguments, but got: load({args[0]}, {args[1]})");
            }

            object doc = CurrentIndexingScope.Current.LoadDocument(null, args[0].AsString(), args[1].AsString());
            if (JavaScriptIndexUtils.GetValue(_engine, doc, out var item))
                return item;

            return DynamicJsNull.ImplicitNull;
        }
        
        private JsValue LoadCompareExchangeValue(JsValue self, JsValue[] args)
        {
            if (args.Length != 1)
                throw new ArgumentException("The cmpxchg(key) method expects one argument, but got: " + args.Length);

            var keyArgument = args[0];
            if (keyArgument.IsNull() || keyArgument.IsUndefined())
                return DynamicJsNull.ImplicitNull;

            if (keyArgument.IsString())
            {
                object value = CurrentIndexingScope.Current.LoadCompareExchangeValue(null, keyArgument.AsString());
                return ConvertToJsValue(value);
            }
            else if (keyArgument.IsArray())
            {
                var keys = keyArgument.AsArray();
                if (keys.Length == 0)
                    return DynamicJsNull.ImplicitNull;

                var values = new JsArray(_engine, keys.Length);
                for (uint i = 0; i < keys.Length; i++)
                {
                    var key = keys[i];
                    if (key.IsString() == false)
                        ThrowInvalidType(key, Types.String);

                    object value = CurrentIndexingScope.Current.LoadCompareExchangeValue(null, key.AsString());
                    values.Push(ConvertToJsValue(value));
                }

                return values;
            }
            else
            {
                throw new InvalidOperationException($"Argument '{keyArgument}' was of type '{keyArgument.Type}', but either string or array of strings was expected.");
            }

            JsValue ConvertToJsValue(object value)
            {
                switch (value)
                {
                    case null:
                        return DynamicJsNull.ImplicitNull;

                    case DynamicNullObject dno:
                        return dno.IsExplicitNull ? DynamicJsNull.ExplicitNull : DynamicJsNull.ImplicitNull;

                    case DynamicBlittableJson dbj:
                        return new BlittableObjectInstance(_engine, null, dbj.BlittableJson, id: null, lastModified: null, changeVector: null);

                    default:
                        return _javaScriptUtils.TranslateToJs(_engine, context: null, value);
                }
            }

            static void ThrowInvalidType(JsValue value, Types expectedType)
            {
                throw new InvalidOperationException($"Argument '{value}' was of type '{value.Type}', but '{expectedType}' was expected.");
            }
        }

        private const string Code = @"
var globalDefinition =
{
    maps: [],
    reduce: null
}

function groupBy(lambda) {
    var reduce = globalDefinition.reduce = { };
    reduce.key = lambda;

    reduce.aggregate = function(reduceFunction){
        reduce.aggregateBy = reduceFunction;
    }
    return reduce;
}

// createSpatialField(wkt: string)
// createSpatialField(lat: number, lng: number)

function createSpatialField() {
    if(arguments.length == 1) {
        return { $spatial: arguments[0] }
}

    return { $spatial: {Lng: arguments[1], Lat: arguments[0]} }
}

function createField(name, value, options) {
    return { $name: name, $value: value, $options: options }
}

function boost(value, boost) {
    return { $value: value, $boost: boost }
}

function createVector(value) {
    return { $vector: { $value: value } }
}

function loadVector(pathToEmbedding, aiTaskIdentifier, embeddingSourceDocumentId, embeddingSourceDocumentCollectionName) {
    if (arguments.length == 2) {
        return { $loadvector: { $name: aiTaskIdentifier, $value: pathToEmbedding } }
    }
    
    return { $loadvector: { $name: aiTaskIdentifier, $value: pathToEmbedding, $embeddingSourceDocumentId: embeddingSourceDocumentId, $embeddingSourceDocumentCollectionName: embeddingSourceDocumentCollectionName } }
}
";

        protected readonly IndexDefinition Definition;
        internal readonly Engine _engine;
        protected readonly JavaScriptUtils _javaScriptUtils;
        private readonly List<JavaScriptMapOperation> _mapOperations;

        public JavaScriptReduceOperation ReduceOperation { get; private set; }

        public void SetBufferPoolForTestingPurposes(UnmanagedBuffersPoolWithLowMemoryHandling bufferPool)
        {
            ReduceOperation?.SetBufferPoolForTestingPurposes(bufferPool);
        }

        public void SetAllocatorForTestingPurposes(ByteStringContext byteStringContext)
        {
            ReduceOperation?.SetAllocatorForTestingPurposes(byteStringContext);
        }

        protected sealed class MapMetadata
        {
            public HashSet<CollectionName> ReferencedCollections;

            public bool HasCompareExchangeReferences;

            public bool HasLoadVector;
            
            public bool HasCreateVector;
            
            public bool LoadVectorIsUsingDefaultCollection;

            public bool HasDynamicLoadVectorPath;

            public Dictionary<string, bool> IsLoadVectorPathConstantByField;
        }
    }
}

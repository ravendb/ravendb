using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Linq.Expressions;
using System.Reflection;
using Sparrow;
using Sparrow.Json;

namespace FastTests.Blittable
{
    /// <summary>
    /// The routine Sparrow.Json.JsonDeserializationBase built at runtime with expression trees, before the readers were generated.
    /// It is kept as it was, apart from naming the helpers that stayed in JsonDeserializationBase, as the reference that
    /// GeneratedJsonDeserializerTests compares every generated reader with. Raven.SourceGenerators mirrors it branch by branch.
    /// </summary>
    internal static class RuntimeJsonDeserializationRoutine
    {
        private static readonly Type[] EmptyTypes = new Type[0];
        private static readonly Dictionary<Type, object> DeserializedTypes = new Dictionary<Type, object>();

        internal static Func<BlittableJsonReaderObject, T> GenerateJsonDeserializationRoutine<T>()
        {
            try
            {
                var type = typeof(T);
                var json = Expression.Parameter(typeof(BlittableJsonReaderObject), "json");

                var vars = new Dictionary<Type, ParameterExpression>();

                if (type == typeof(BlittableJsonReaderArray))
                {
                    return null;
                }

                var createFromBlittableJsonAttribute = type.GetCustomAttribute(typeof(CreateFromBlittableJsonAttribute), inherit: false);
                if (createFromBlittableJsonAttribute != null)
                {
                    var methodToCall = type.GetMethod("CreateFromBlittableJson", BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static);
                    if (methodToCall == null)
                        throw new InvalidOperationException($"Could not find 'CreateFromBlittableJson' method in '{type.Name}' type.");

                    var expression = Expression.Call(methodToCall, json);

                    var l = Expression.Lambda<Func<BlittableJsonReaderObject, T>>(expression, json);
                    return l.Compile();
                }

                var ctor = type
                    .GetConstructors(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic)
                    .FirstOrDefault(x => x.GetParameters().Length == 0);
                var instance = ctor != null
                    ? Expression.New(ctor)
                    : Expression.New(type);

                var interfaces = type.GetInterfaces();
                if (interfaces.Contains(typeof(IFillFromBlittableJson)))
                {
                    var obj = Expression.Parameter(type, "obj");
                    var methodToCall = typeof(IFillFromBlittableJson).GetMethod(nameof(IFillFromBlittableJson.FillFromBlittableJson), BindingFlags.Public | BindingFlags.Instance);

                    var returnTarget = Expression.Label(type);

                    var block = Expression.Block(
                        new[] { obj },
                        Expression.Assign(obj, Expression.MemberInit(instance)),
                        Expression.Call(obj, methodToCall, json),
                        Expression.Return(returnTarget, obj, type),
                        Expression.Label(returnTarget, Expression.Default(type))
                    );

                    var l = Expression.Lambda<Func<BlittableJsonReaderObject, T>>(block, json);
                    return l.Compile();
                }

                var result = Expression.Variable(typeof(T), "result");
                var assign = Expression.Assign(result, instance);

                var expressionBuilder = new List<Expression>
                {
                    assign
                };
                foreach (var fieldInfo in typeof(T).GetFields(BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance))
                {
                    if ((fieldInfo.IsPublic == false) && (fieldInfo.IsDefined(typeof(ForceJsonSerializationAttribute)) == false))
                        continue;

                    if (fieldInfo.IsStatic || fieldInfo.IsDefined(typeof(JsonDeserializationIgnoreAttribute)))
                        continue;

                    if (fieldInfo.IsPublic && fieldInfo.IsInitOnly)
                        ThrowDeserializationError(type, fieldInfo);

                    var fieldValue = GetValue(fieldInfo.Name, fieldInfo.FieldType, fieldInfo.GetCustomAttributes().ToList(), json, vars);
                    var access = Expression.MakeMemberAccess(result, fieldInfo);
                    SetValue(fieldInfo.FieldType, access, fieldValue);
                }

                foreach (var propertyInfo in typeof(T).GetProperties(BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance))
                {
                    if ((propertyInfo.GetGetMethod(true)?.IsPublic == false) &&
                        propertyInfo.IsDefined(typeof(ForceJsonSerializationAttribute)) == false)
                        continue;

                    if (propertyInfo.CanWrite == false || propertyInfo.IsDefined(typeof(JsonDeserializationIgnoreAttribute)))
                        continue;

                    var propertyValue = GetValue(propertyInfo.Name, propertyInfo.PropertyType, propertyInfo.GetCustomAttributes().ToList(), json, vars);
                    var access = Expression.MakeMemberAccess(result, propertyInfo);
                    SetValue(propertyInfo.PropertyType, access, propertyValue);
                }

                expressionBuilder.Add(result);
                var conversionFuncBody = Expression.Block(vars.Values.Concat(new[] { result }), expressionBuilder);

                if (interfaces.Contains(typeof(IPostJsonDeserialization)))
                {
                    var obj = Expression.Parameter(type, "obj");
                    var methodToCall = typeof(IPostJsonDeserialization).GetMethod(nameof(IPostJsonDeserialization.PostDeserialization), BindingFlags.Public | BindingFlags.Instance);
                    var returnTarget = Expression.Label(type);

                    var block = Expression.Block(
                        new[] { obj },
                        Expression.Assign(obj, conversionFuncBody),
                        Expression.Call(obj, methodToCall),
                        Expression.Return(returnTarget, obj, type),
                        Expression.Label(returnTarget, Expression.Default(type))
                    );
                    var l = Expression.Lambda<Func<BlittableJsonReaderObject, T>>(block, json);
                    return l.Compile();
                }

                var lambda = Expression.Lambda<Func<BlittableJsonReaderObject, T>>(conversionFuncBody, json);
                return lambda.Compile();

                void SetValue(Type memberType, MemberExpression access, MethodCallExpression value)
                {
                    if (vars.ContainsKey(memberType))
                    {
                        // read directly from the json, and set only if found.
                        expressionBuilder.Add(Expression.IfThen(value, Expression.Assign(access, vars[memberType])));
                    }
                    else
                    {
                        // call function to read from the json
                        expressionBuilder.Add(Expression.Assign(access, value));
                    }
                }
            }
            catch (Exception e)
            {
                return FailureBuildingJsonParser<T>(e);
            }
        }

        private static Func<BlittableJsonReaderObject, T> FailureBuildingJsonParser<T>(Exception e)
        {
            return o => throw new InvalidOperationException($"Could not build json parser for {typeof(T).FullName}", e);
        }

        private static void ThrowDeserializationError(Type type, FieldInfo fieldInfo)
        {
            throw new InvalidOperationException($"Cannot create deserialization routine for '{type.FullName}' because '{fieldInfo.Name}' is readonly field");
        }

        private static MethodCallExpression GetValue(string propertyName, Type propertyType, List<Attribute> customAttributes, ParameterExpression json, Dictionary<Type, ParameterExpression> vars)
        {
            var type = Nullable.GetUnderlyingType(propertyType) ?? propertyType;

            if (type == typeof(string) ||
                type == typeof(char) ||
                type == typeof(bool) ||
                type == typeof(long) ||
                type == typeof(ulong) ||
                type == typeof(int) ||
                type == typeof(uint) ||
                type == typeof(float) ||
                type == typeof(double) ||
                type == typeof(decimal) ||
                type.IsEnum ||
                type == typeof(Guid) ||
                type == typeof(DateTime) ||
                type == typeof(DateTimeOffset) ||
                type == typeof(BlittableJsonReaderArray) ||
                type == typeof(BlittableJsonReaderObject))
            {
                var value = GetParameter(propertyType, vars);

                Type[] genericTypes;
                if (type == typeof(string) || type == typeof(double)) // we support direct conversion to these types
                    genericTypes = EmptyTypes;
                else
                    genericTypes = new[] { propertyType };

                return Expression.Call(json, nameof(BlittableJsonReaderObject.TryGet), genericTypes, Expression.Constant(propertyName), value);
            }

            if (type == typeof(TimeSpan))
            {
                var value = GetParameter(propertyType, vars);
                var methodToCall = typeof(JsonDeserializationBase)
                    .GetMethod(propertyType == typeof(TimeSpan) ? nameof(JsonDeserializationBase.TryGetTimeSpan) : nameof(JsonDeserializationBase.TryGetNullableTimeSpan), BindingFlags.NonPublic | BindingFlags.Static);

                return Expression.Call(methodToCall, json, Expression.Constant(propertyName), value);
            }

            if (type == typeof(Size))
            {
                var value = GetParameter(propertyType, vars);
                var methodToCall = typeof(JsonDeserializationBase)
                    .GetMethod(propertyType == typeof(Size) ? nameof(JsonDeserializationBase.TryGetSize) : nameof(JsonDeserializationBase.TryGetNullableSize), BindingFlags.NonPublic | BindingFlags.Static);

                return Expression.Call(methodToCall, json, Expression.Constant(propertyName), value);
            }

            if (propertyType.IsGenericType)
            {
                var genericTypeDefinition = propertyType.GetGenericTypeDefinition();
                if (genericTypeDefinition == typeof(Dictionary<,>) || genericTypeDefinition == typeof(IDictionary<,>))
                {
                    var valueType = propertyType.GenericTypeArguments[1];
                    if (valueType == typeof(string))
                    {
                        var keyType = propertyType.GenericTypeArguments[0];
                        if (keyType == typeof(string))
                        {
                            var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionaryOfString), BindingFlags.NonPublic | BindingFlags.Static);
                            return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                        }
                        if (keyType.IsEnum)
                        {
                            var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionaryOfEnumKeys), BindingFlags.NonPublic | BindingFlags.Static)
                                .MakeGenericMethod(keyType);
                            return Expression.Call(methodToCall, json, Expression.Constant(propertyName));
                        }

                        if (keyType.IsPrimitive)
                        {
                            var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionaryOfPrimitiveKeys), BindingFlags.NonPublic | BindingFlags.Static)
                                .MakeGenericMethod(keyType);
                            return Expression.Call(methodToCall, json, Expression.Constant(propertyName));
                        }

                        throw new NotSupportedException($"{propertyName} of type {propertyType.FullName} is not supported by the deserializer, please add support to it");
                    }
                    if (valueType == typeof(Dictionary<string, string[]>))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionaryOfDictionaryOfStringArray), BindingFlags.NonPublic | BindingFlags.Static);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType == typeof(Dictionary<string, double[]>))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionaryOfDictionaryOfDoubleArray), BindingFlags.NonPublic | BindingFlags.Static);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType == typeof(string[]))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionaryOfStringArray), BindingFlags.NonPublic | BindingFlags.Static);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType == typeof(double[]))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionaryOfDoubleArray), BindingFlags.NonPublic | BindingFlags.Static);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType == typeof(List<string>))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionaryOfStringList), BindingFlags.NonPublic | BindingFlags.Static);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType.IsGenericType && valueType.GetGenericTypeDefinition() == typeof(List<>))
                    {
                        var listType = valueType.GenericTypeArguments[0];
                        var converterExpression = Expression.Constant(GetConverterFromCache(listType));
                        var keyType = propertyType.GenericTypeArguments[0];
                        
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionaryOfList), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(keyType, listType);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes), converterExpression);
                    }
                    if (valueType.IsEnum)
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionaryOfEnum), BindingFlags.NonPublic | BindingFlags.Static);
                        methodToCall = methodToCall.MakeGenericMethod(valueType);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType == typeof(long) ||
                        valueType == typeof(double))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionaryOfPrimitive), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(valueType);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    else
                    {
                        ConstantExpression converterExpression;
                        if (valueType == typeof(BlittableJsonReaderObject))
                            converterExpression = Expression.Constant(null, typeof(Func<BlittableJsonReaderObject, BlittableJsonReaderObject>));
                        else
                            converterExpression = Expression.Constant(GetConverterFromCache(valueType));

                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToDictionary), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(propertyType.GenericTypeArguments[0], valueType);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes), converterExpression);
                    }
                }
                
                if (propertyType == typeof(List<string[]>))
                {
                    var method = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToListOfStringArray), BindingFlags.NonPublic | BindingFlags.Static);
                    return Expression.Call(method, json, Expression.Constant(propertyName));
                }

                var isReadOnlyListOfStrings = propertyType == typeof(IReadOnlyList<string>);
                if (propertyType == typeof(List<string>) || propertyType == typeof(HashSet<string>) || isReadOnlyListOfStrings)
                {
                    if (isReadOnlyListOfStrings)
                        propertyType = typeof(List<string>);

                    var method = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToCollectionOfString), BindingFlags.NonPublic | BindingFlags.Static);
                    method = method.MakeGenericMethod(propertyType);
                    return Expression.Call(method, json, Expression.Constant(propertyName));
                }
                if (genericTypeDefinition == typeof(List<>) || genericTypeDefinition == typeof(IReadOnlyList<>))
                {
                    var valueType = propertyType.GenericTypeArguments[0];
                    var converterExpression = Expression.Constant(GetConverterFromCache(valueType));
                    var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToList), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(valueType);
                    return Expression.Call(methodToCall, json, Expression.Constant(propertyName), converterExpression);
                }

                if (genericTypeDefinition == typeof(HashSet<>))
                {
                    var valueType = propertyType.GenericTypeArguments[0];
                    var converterExpression = Expression.Constant(GetConverterFromCache(valueType));
                    var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToHashSet), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(valueType);
                    return Expression.Call(methodToCall, json, Expression.Constant(propertyName), converterExpression);
                }
            }

            // Ignore types
            /*if (type == typeof(IDisposable))
            {
                return Expression.Default(type);
            }*/
            if (propertyType == typeof(string[]))
            {
                var method = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToArrayOfString), BindingFlags.NonPublic | BindingFlags.Static);
                return Expression.Call(method, json, Expression.Constant(propertyName));
            }
            if (propertyType == typeof(double[]))
            {
                var method = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToArrayOfDouble), BindingFlags.NonPublic | BindingFlags.Static);
                return Expression.Call(method, json, Expression.Constant(propertyName));
            }

            if (propertyType.IsArray)
            {
                var valueType = propertyType.GetElementType();
                var converterExpression = Expression.Constant(GetConverterFromCache(valueType));
                var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToArray), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(valueType);
                return Expression.Call(methodToCall, json, Expression.Constant(propertyName), converterExpression);
            }

            // extract proper value from blittable if we have relevant type
            if (propertyType == typeof(object) || propertyType.IsPrimitive)
            {
                var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.GetPrimitiveProperty), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(propertyType);
                return Expression.Call(methodToCall, json, Expression.Constant(propertyName));
            }

            var createFromBlittableJsonAttribute = propertyType.GetCustomAttribute(typeof(CreateFromBlittableJsonAttribute), inherit: false);
            if (createFromBlittableJsonAttribute != null)
            {
                var createFromBlittableJsonMethod = propertyType.GetMethod("CreateFromBlittableJson", BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Static);
                if (createFromBlittableJsonMethod == null)
                    throw new InvalidOperationException($"Could not find 'CreateFromBlittableJson' method in '{propertyType.Name}' type.");

                var methodToCall = typeof(RuntimeJsonDeserializationRoutine).GetMethod(nameof(CreateFromBlittableJson), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(propertyType);
                return Expression.Call(methodToCall, json, Expression.Constant(propertyName), Expression.Constant(createFromBlittableJsonMethod));
            }

            // ToObject
            {
                var converterExpression = Expression.Constant(GetConverterFromCache(propertyType));
                var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(JsonDeserializationBase.ToObject), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(propertyType);
                return Expression.Call(methodToCall, json, Expression.Constant(propertyName), converterExpression);
            }

            // throw new InvalidOperationException($"We weren't able to convert the property '{propertyName}' of type '{type}'.");

            static ConstantExpression GetJsonDeserializationDictionaryAttribute(List<Attribute> customAttributes)
            {
                return Expression.Constant(customAttributes.SingleOrDefault(x => x is JsonDeserializationStringDictionaryAttribute) as JsonDeserializationStringDictionaryAttribute, typeof(JsonDeserializationStringDictionaryAttribute));
            }
        }

        private static object GetConverterFromCache(Type propertyType)
        {
            lock (DeserializedTypes)
            {
                object converter;
                if (DeserializedTypes.TryGetValue(propertyType, out converter) == false)
                {
                    DeserializedTypes[propertyType] = null; // prevent recursive call
                    DeserializedTypes[propertyType] = converter = typeof(RuntimeJsonDeserializationRoutine)
                        .GetMethod(nameof(GenerateJsonDeserializationRoutine), BindingFlags.NonPublic | BindingFlags.Static)
                        .MakeGenericMethod(propertyType)
                        .Invoke(null, null);
                }
                Debug.Assert(converter != null, "Convertor is null probably due to recursive call.");
                return converter;
            }
        }

        private static ParameterExpression GetParameter(Type type, Dictionary<Type, ParameterExpression> vars)
        {
            if (vars.TryGetValue(type, out ParameterExpression value) == false)
            {
                value = Expression.Variable(type, type.Name);
                vars[type] = value;
            }
            return value;
        }

        private static T CreateFromBlittableJson<T>(BlittableJsonReaderObject json, string name, MethodInfo methodToCall)
        {
            if (json.TryGet(name, out BlittableJsonReaderObject obj) == false || obj == null)
                return default;

            return (T)methodToCall.Invoke(null, new[] { obj });
        }
    }
}

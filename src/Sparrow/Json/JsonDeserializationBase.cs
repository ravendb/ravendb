using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Linq.Expressions;
using System.Reflection;

namespace Sparrow.Json
{
    internal class JsonDeserializationBase
    {
        private static readonly Type[] EmptyTypes = new Type[0];
        private static readonly Dictionary<Type, object> DeserializedTypes = new Dictionary<Type, object>();

        protected internal static Func<BlittableJsonReaderObject, T> GenerateJsonDeserializationRoutine<T>()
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
                    .GetMethod(propertyType == typeof(TimeSpan) ? nameof(TryGetTimeSpan) : nameof(TryGetNullableTimeSpan), BindingFlags.NonPublic | BindingFlags.Static);

                return Expression.Call(methodToCall, json, Expression.Constant(propertyName), value);
            }

            if (type == typeof(Size))
            {
                var value = GetParameter(propertyType, vars);
                var methodToCall = typeof(JsonDeserializationBase)
                    .GetMethod(propertyType == typeof(Size) ? nameof(TryGetSize) : nameof(TryGetNullableSize), BindingFlags.NonPublic | BindingFlags.Static);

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
                            var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionaryOfString), BindingFlags.NonPublic | BindingFlags.Static);
                            return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                        }
                        if (keyType.IsEnum)
                        {
                            var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionaryOfEnumKeys), BindingFlags.NonPublic | BindingFlags.Static)
                                .MakeGenericMethod(keyType);
                            return Expression.Call(methodToCall, json, Expression.Constant(propertyName));
                        }

                        if (keyType.IsPrimitive)
                        {
                            var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionaryOfPrimitiveKeys), BindingFlags.NonPublic | BindingFlags.Static)
                                .MakeGenericMethod(keyType);
                            return Expression.Call(methodToCall, json, Expression.Constant(propertyName));
                        }

                        throw new NotSupportedException($"{propertyName} of type {propertyType.FullName} is not supported by the deserializer, please add support to it");
                    }
                    if (valueType == typeof(Dictionary<string, string[]>))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionaryOfDictionaryOfStringArray), BindingFlags.NonPublic | BindingFlags.Static);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType == typeof(Dictionary<string, double[]>))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionaryOfDictionaryOfDoubleArray), BindingFlags.NonPublic | BindingFlags.Static);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType == typeof(string[]))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionaryOfStringArray), BindingFlags.NonPublic | BindingFlags.Static);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType == typeof(double[]))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionaryOfDoubleArray), BindingFlags.NonPublic | BindingFlags.Static);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType == typeof(List<string>))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionaryOfStringList), BindingFlags.NonPublic | BindingFlags.Static);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType.IsGenericType && valueType.GetGenericTypeDefinition() == typeof(List<>))
                    {
                        var listType = valueType.GenericTypeArguments[0];
                        var converterExpression = Expression.Constant(GetConverterFromCache(listType));
                        var keyType = propertyType.GenericTypeArguments[0];
                        
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionaryOfList), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(keyType, listType);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes), converterExpression);
                    }
                    if (valueType.IsEnum)
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionaryOfEnum), BindingFlags.NonPublic | BindingFlags.Static);
                        methodToCall = methodToCall.MakeGenericMethod(valueType);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    if (valueType == typeof(long) ||
                        valueType == typeof(double))
                    {
                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionaryOfPrimitive), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(valueType);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes));
                    }
                    else
                    {
                        ConstantExpression converterExpression;
                        if (valueType == typeof(BlittableJsonReaderObject))
                            converterExpression = Expression.Constant(null, typeof(Func<BlittableJsonReaderObject, BlittableJsonReaderObject>));
                        else
                            converterExpression = Expression.Constant(GetConverterFromCache(valueType));

                        var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToDictionary), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(propertyType.GenericTypeArguments[0], valueType);
                        return Expression.Call(methodToCall, json, Expression.Constant(propertyName), GetJsonDeserializationDictionaryAttribute(customAttributes), converterExpression);
                    }
                }
                
                if (propertyType == typeof(List<string[]>))
                {
                    var method = typeof(JsonDeserializationBase).GetMethod(nameof(ToListOfStringArray), BindingFlags.NonPublic | BindingFlags.Static);
                    return Expression.Call(method, json, Expression.Constant(propertyName));
                }

                var isReadOnlyListOfStrings = propertyType == typeof(IReadOnlyList<string>);
                if (propertyType == typeof(List<string>) || propertyType == typeof(HashSet<string>) || isReadOnlyListOfStrings)
                {
                    if (isReadOnlyListOfStrings)
                        propertyType = typeof(List<string>);

                    var method = typeof(JsonDeserializationBase).GetMethod(nameof(ToCollectionOfString), BindingFlags.NonPublic | BindingFlags.Static);
                    method = method.MakeGenericMethod(propertyType);
                    return Expression.Call(method, json, Expression.Constant(propertyName));
                }
                if (genericTypeDefinition == typeof(List<>) || genericTypeDefinition == typeof(IReadOnlyList<>))
                {
                    var valueType = propertyType.GenericTypeArguments[0];
                    var converterExpression = Expression.Constant(GetConverterFromCache(valueType));
                    var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToList), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(valueType);
                    return Expression.Call(methodToCall, json, Expression.Constant(propertyName), converterExpression);
                }

                if (genericTypeDefinition == typeof(HashSet<>))
                {
                    var valueType = propertyType.GenericTypeArguments[0];
                    var converterExpression = Expression.Constant(GetConverterFromCache(valueType));
                    var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToHashSet), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(valueType);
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
                var method = typeof(JsonDeserializationBase).GetMethod(nameof(ToArrayOfString), BindingFlags.NonPublic | BindingFlags.Static);
                return Expression.Call(method, json, Expression.Constant(propertyName));
            }
            if (propertyType == typeof(double[]))
            {
                var method = typeof(JsonDeserializationBase).GetMethod(nameof(ToArrayOfDouble), BindingFlags.NonPublic | BindingFlags.Static);
                return Expression.Call(method, json, Expression.Constant(propertyName));
            }

            if (propertyType.IsArray)
            {
                var valueType = propertyType.GetElementType();
                var converterExpression = Expression.Constant(GetConverterFromCache(valueType));
                var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToArray), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(valueType);
                return Expression.Call(methodToCall, json, Expression.Constant(propertyName), converterExpression);
            }

            // extract proper value from blittable if we have relevant type
            if (propertyType == typeof(object) || propertyType.IsPrimitive)
            {
                var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(GetPrimitiveProperty), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(propertyType);
                return Expression.Call(methodToCall, json, Expression.Constant(propertyName));
            }

            var createFromBlittableJsonAttribute = propertyType.GetCustomAttribute(typeof(CreateFromBlittableJsonAttribute), inherit: false);
            if (createFromBlittableJsonAttribute != null)
            {
                var createFromBlittableJsonMethod = propertyType.GetMethod("CreateFromBlittableJson", BindingFlags.NonPublic | BindingFlags.Public | BindingFlags.Static);
                if (createFromBlittableJsonMethod == null)
                    throw new InvalidOperationException($"Could not find 'CreateFromBlittableJson' method in '{propertyType.Name}' type.");

                var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(CreateFromBlittableJson), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(propertyType);
                return Expression.Call(methodToCall, json, Expression.Constant(propertyName), Expression.Constant(createFromBlittableJsonMethod));
            }

            // ToObject
            {
                var converterExpression = Expression.Constant(GetConverterFromCache(propertyType));
                var methodToCall = typeof(JsonDeserializationBase).GetMethod(nameof(ToObject), BindingFlags.NonPublic | BindingFlags.Static).MakeGenericMethod(propertyType);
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
                    DeserializedTypes[propertyType] = converter = typeof(JsonDeserializationBase)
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
            ParameterExpression value;
            if (vars.TryGetValue(type, out value) == false)
            {
                value = Expression.Variable(type, type.Name);
                vars[type] = value;
            }
            return value;
        }

        protected static unsafe Dictionary<string, T> ToDictionaryOfPrimitive<T>(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
            where T : struct
        {
            var dic = new Dictionary<string, T>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            var prop = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int i = 0; i < properties.Size; i++)
            {
                obj.GetPropertyByIndex(properties.Properties[i], ref prop);
                dic[prop.Name] = (T)prop.Value;
            }
            return dic;
        }

        protected static unsafe Dictionary<TK, TV> ToDictionary<TK, TV>(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute, Func<BlittableJsonReaderObject, TV> converter)
        {
            var isStringKey = typeof(TK) == typeof(string);
            IEqualityComparer<TK> comparer = default;

            if (isStringKey)
                // we need to deserialize it as we got it, keys could be case sensitive - RavenDB-8713
                comparer = (IEqualityComparer<TK>)GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.Ordinal);

            var dictionary = new Dictionary<TK, TV>(comparer); 

            BlittableJsonReaderObject obj;
            if (json.TryGet(name, out obj) == false || obj == null)
                return dictionary;

            var prop = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int i = 0; i < properties.Size; i++)
            {
                obj.GetPropertyByIndex(properties.Properties[i], ref prop);
                string propertyName = prop.Name;
                object val = prop.Value;

                TK key = isStringKey
                    ? (TK)(object)propertyName
                    : (TK)Convert.ChangeType(propertyName, typeof(TK));

                var typeOfValue = typeof(TV);
                if (typeOfValue.IsConstructedGenericType && typeOfValue.GetGenericTypeDefinition() == typeof(Dictionary<,>))
                {
                    var keyType = typeOfValue.GenericTypeArguments[0];
                    var valueType = typeOfValue.GenericTypeArguments[1];
                    var newConverter = GetConverterFromCache(valueType);
                    var methodInfo = typeof(JsonDeserializationBase)
                        .GetMethod("ToDictionary", BindingFlags.NonPublic | BindingFlags.Static);
                    var method = methodInfo.MakeGenericMethod(keyType, valueType);
                    var result = method.Invoke(null, new object[] { obj, propertyName, jsonDeserializationDictionaryAttribute, newConverter });
                    dictionary[key] = (TV)Convert.ChangeType(result, typeOfValue);
                }
                else
                {
                    if (typeOfValue != typeof(object) && typeOfValue != typeof(BlittableJsonReaderObject) &&
                        val is BlittableJsonReaderObject blittableJsonReaderObject)
                    {
                        dictionary[key] = converter(blittableJsonReaderObject);
                    }
                    else
                    {
                        if (val is BlittableJsonReaderArray)
                            ThrowNotSupportedBlittableArray(propertyName);

                        obj.TryGet(propertyName, out TV value);
                        dictionary[key] = value;
                    }
                }
            }
            return dictionary;
        }

        private static void ThrowNotSupportedBlittableArray(string propertyName)
        {
            throw new ArgumentException($"Not supported BlittableJsonReaderArray, property name: {propertyName}");
        }

        protected static T CreateFromBlittableJson<T>(BlittableJsonReaderObject json, string name, MethodInfo methodToCall)
        {
            if (json.TryGet(name, out BlittableJsonReaderObject obj) == false || obj == null)
                return default;

            return (T)methodToCall.Invoke(null, new[] { obj });
        }

        protected static unsafe Dictionary<string, TEnum> ToDictionaryOfEnum<TEnum>(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, TEnum>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            var prop = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int i = 0; i < properties.Size; i++)
            {
                obj.GetPropertyByIndex(properties.Properties[i], ref prop);
                BlittableJsonReaderObject.ConvertType(prop.Value, out string val);
                dic[prop.Name] = (TEnum)Enum.Parse(typeof(TEnum), val, true);
            }
            return dic;
        }

        protected static unsafe Dictionary<TKey, string> ToDictionaryOfPrimitiveKeys<TKey>(BlittableJsonReaderObject json, string name)
        {
            var dic = new Dictionary<TKey, string>();

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            var type = typeof(TKey);

            var prop = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int i = 0; i < properties.Size; i++)
            {
                obj.GetPropertyByIndex(properties.Properties[i], ref prop);
                var key = (TKey)Convert.ChangeType((string)prop.Name, type);
                dic[key] = prop.Value?.ToString();
            }
            return dic;
        }

        protected static unsafe Dictionary<TEnum, string> ToDictionaryOfEnumKeys<TEnum>(BlittableJsonReaderObject json, string name)
        {
            var dic = new Dictionary<TEnum, string>();

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            var prop = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int i = 0; i < properties.Size; i++)
            {
                obj.GetPropertyByIndex(properties.Properties[i], ref prop);
                dic[(TEnum)Enum.Parse(typeof(TEnum), prop.Name, true)] = prop.Value?.ToString();
            }
            return dic;
        }

        protected static unsafe Dictionary<string, string> ToDictionaryOfString(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, string>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            var prop = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int i = 0; i < properties.Size; i++)
            {
                obj.GetPropertyByIndex(properties.Properties[i], ref prop);
                dic[prop.Name] = prop.Value?.ToString();
            }
            return dic;
        }

        protected static unsafe Dictionary<TK, List<TV>> ToDictionaryOfList<TK, TV>(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute, Func<BlittableJsonReaderObject, TV> converter)
        {
            var type = typeof(TK);
            Dictionary<TK, List<TV>> dic;

            if (type == typeof(string))
            {
                var comparer = GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase);
                dic = (Dictionary<TK, List<TV>>)(object)new Dictionary<string, List<TV>>(comparer);
            }
            else
            {
                dic = new Dictionary<TK, List<TV>>();
            }

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;
            
            var isPrimitiveValue = typeof(TV).IsPrimitive;
            var prop = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int i = 0; i < properties.Size; i++)
            {
                obj.GetPropertyByIndex(properties.Properties[i], ref prop);
                BlittableJsonReaderObject.ConvertType(prop.Value, out BlittableJsonReaderArray array);

                var list = new List<TV>(array.Length);

                if (isPrimitiveValue)
                {
                    foreach (TV item in array)
                    {
                        list.Add(item);
                    }
                }
                else
                {
                    foreach (BlittableJsonReaderObject item in array)
                    {
                        list.Add(converter(item));
                    }
                }

                var key = (TK)Convert.ChangeType((string)prop.Name, type);
                dic[key] = list;
            }
            return dic;
        }

        protected static unsafe Dictionary<string, List<string>> ToDictionaryOfStringList(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, List<string>>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            var prop = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int i = 0; i < properties.Size; i++)
            {
                obj.GetPropertyByIndex(properties.Properties[i], ref prop);
                BlittableJsonReaderObject.ConvertType(prop.Value, out BlittableJsonReaderArray array);

                var list = new List<string>(array.Length);
                foreach (object item in array)
                {
                    list.Add(item?.ToString());
                }
                dic[prop.Name] = list;
            }
            return dic;
        }

        protected static unsafe Dictionary<string, string[]> ToDictionaryOfStringArray(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, string[]>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            var prop = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int propIndex = 0; propIndex < properties.Size; propIndex++)
            {
                obj.GetPropertyByIndex(properties.Properties[propIndex], ref prop);
                BlittableJsonReaderObject.ConvertType(prop.Value, out BlittableJsonReaderArray val);

                var array = new string[val.Length];
                for (int i = 0; i < val.Length; i++)
                {
                    array[i] = val[i]?.ToString();
                }
                dic[prop.Name] = array;
            }
            return dic;
        }

        protected static unsafe Dictionary<string, double[]> ToDictionaryOfDoubleArray(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, double[]>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            var prop = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int propIndex = 0; propIndex < properties.Size; propIndex++)
            {
                obj.GetPropertyByIndex(properties.Properties[propIndex], ref prop);
                BlittableJsonReaderObject.ConvertType(prop.Value, out BlittableJsonReaderArray val);

                var array = new double[val.Length];
                for (int i = 0; i < val.Length; i++)
                {
                    array[i] = Convert.ToDouble(val[i]);
                }
                dic[prop.Name] = array;
            }
            return dic;
        }

        protected static unsafe Dictionary<string, Dictionary<string, string[]>> ToDictionaryOfDictionaryOfStringArray(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, Dictionary<string, string[]>>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            var outerProp = new BlittableJsonReaderObject.PropertyDetails();
            var innerProp = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int propIndex = 0; propIndex < properties.Size; propIndex++)
            {
                obj.GetPropertyByIndex(properties.Properties[propIndex], ref outerProp);
                BlittableJsonReaderObject.ConvertType(outerProp.Value, out BlittableJsonReaderObject result);

                var prop = new Dictionary<string, string[]>();
                dic[outerProp.Name] = prop;
                using var innerProperties = result.GetPropertiesByInsertionOrder();
                for (int innerIndex = 0; innerIndex < innerProperties.Size; innerIndex++)
                {
                    result.GetPropertyByIndex(innerProperties.Properties[innerIndex], ref innerProp);
                    BlittableJsonReaderObject.ConvertType(innerProp.Value, out BlittableJsonReaderArray val);

                    var array = new string[val.Length];
                    for (int i = 0; i < val.Length; i++)
                    {
                        array[i] = val[i]?.ToString();
                    }
                    prop[innerProp.Name] = array;
                }
            }
            return dic;
        }

        protected static unsafe Dictionary<string, Dictionary<string, double[]>> ToDictionaryOfDictionaryOfDoubleArray(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, Dictionary<string, double[]>>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            var outerProp = new BlittableJsonReaderObject.PropertyDetails();
            var innerProp = new BlittableJsonReaderObject.PropertyDetails();
            using var properties = obj.GetPropertiesByInsertionOrder();
            for (int propIndex = 0; propIndex < properties.Size; propIndex++)
            {
                obj.GetPropertyByIndex(properties.Properties[propIndex], ref outerProp);
                BlittableJsonReaderObject.ConvertType(outerProp.Value, out BlittableJsonReaderObject result);

                var prop = new Dictionary<string, double[]>();
                dic[outerProp.Name] = prop;
                using var innerProperties = result.GetPropertiesByInsertionOrder();
                for (int innerIndex = 0; innerIndex < innerProperties.Size; innerIndex++)
                {
                    result.GetPropertyByIndex(innerProperties.Properties[innerIndex], ref innerProp);
                    BlittableJsonReaderObject.ConvertType(innerProp.Value, out BlittableJsonReaderArray val);

                    var array = new double[val.Length];
                    for (int i = 0; i < val.Length; i++)
                    {
                        array[i] = (double)val[i];
                    }
                    prop[innerProp.Name] = array;
                }
            }
            return dic;
        }
        
        protected static List<string[]> ToListOfStringArray(BlittableJsonReaderObject json, string name)
        {
            var collection = new List<string[]>();

            if (json.TryGet(name, out BlittableJsonReaderArray jsonList) == false || jsonList == null)
                return collection;

            foreach (BlittableJsonReaderArray jsonArray in jsonList)
            {
                var items = new string[jsonArray.Length];
                for (int i = 0; i < jsonArray.Length; i++)
                {
                    items[i] = jsonArray[i].ToString();
                }
                collection.Add(items);
            }
            

            return collection;
        }


        protected static TCollection ToCollectionOfString<TCollection>(BlittableJsonReaderObject json, string name)
            where TCollection : ICollection<string>, new()
        {
            var collection = new TCollection();

            BlittableJsonReaderArray jsonArray;
            if (json.TryGet(name, out jsonArray) == false || jsonArray == null)
                return collection;

            foreach (var value in jsonArray)
                collection.Add(value.ToString());

            return collection;
        }

        protected static string[] ToArrayOfString(BlittableJsonReaderObject json, string name)
        {
            var collection = new List<string>();

            BlittableJsonReaderArray jsonArray;
            if (json.TryGet(name, out jsonArray) == false || jsonArray == null)
                return collection.ToArray();

            foreach (var value in jsonArray)
                collection.Add(value?.ToString());

            return collection.ToArray();
        }

        protected static double[] ToArrayOfDouble(BlittableJsonReaderObject json, string name)
        {
            var collection = new List<double>();

            BlittableJsonReaderArray jsonArray;
            if (json.TryGet(name, out jsonArray) == false || jsonArray == null)
                return collection.ToArray();

            foreach (var value in jsonArray)
                collection.Add(Convert.ToDouble(value));

            return collection.ToArray();
        }

        protected static T GetPrimitiveProperty<T>(BlittableJsonReaderObject json, string prop)
        {
            if (json.TryGet(prop, out T val) == false)
                ThrowInvalidPrimitiveCastException(prop, typeof(T).Name, json);

            return val;
        }

        private static void ThrowInvalidPrimitiveCastException(string prop, string type, BlittableJsonReaderObject json)
        {
            throw new InvalidCastException($"Failed to fetch property name = {prop} of type {type} from json with value : [{json}]");
        }

        protected static T ToObject<T>(BlittableJsonReaderObject json, string name, Func<BlittableJsonReaderObject, T> converter) where T : new()
        {
            if (json.TryGet(name, out BlittableJsonReaderObject obj) == false || obj == null)
            {
                return default(T);
            }

            return converter(obj);
        }

        protected static HashSet<T> ToHashSet<T>(BlittableJsonReaderObject json, string name, Func<BlittableJsonReaderObject, T> converter)
        {
            var hashset = new HashSet<T>();

            if (json.TryGet(name, out BlittableJsonReaderArray array) == false || array == null)
                return hashset;

            foreach (object item in array)
            {
                if (item == null)
                {
                    hashset.Add(default);
                    continue;
                }
                
                if (item is BlittableJsonReaderObject bjro)
                {
                    hashset.Add(converter(bjro));
                    continue;
                }

                if (item is LazyStringValue enumItem && typeof(T).IsEnum)
                {
                    hashset.Add((T) Enum.Parse(typeof(T), enumItem));
                    continue;
                }

                object copy = item;

                if (item is LazyStringValue lsv && IsNumeric<T>())
                {
                    copy = new LazyNumberValue(lsv);
                }

                hashset.Add((T)Convert.ChangeType(copy, typeof(T)));
            }

            return hashset;
        }

        protected static List<T> ToList<T>(BlittableJsonReaderObject json, string name, Func<BlittableJsonReaderObject, T> converter)
        {
            var list = new List<T>();

            if (json.TryGet(name, out BlittableJsonReaderArray array) == false || array == null)
                return list;

            foreach (object item in array)
            {
                if (item == null)
                {
                    list.Add(default);
                    continue;
                }

                if (item is BlittableJsonReaderObject bjro)
                {
                    list.Add(converter(bjro));
                    continue;
                }

                if (item is LazyStringValue enumItem && typeof(T).IsEnum)
                {
                    list.Add((T) Enum.Parse(typeof(T), enumItem));
                    continue;
                }

                object copy = item;

                if (item is LazyStringValue lsv && IsNumeric<T>())
                {
                    copy = new LazyNumberValue(lsv);
                }

                list.Add((T)Convert.ChangeType(copy, typeof(T)));
            }

            return list;
        }

        protected static T[] ToArray<T>(BlittableJsonReaderObject json, string name, Func<BlittableJsonReaderObject, T> converter)
        {
            var list = new List<T>();

            if (json.TryGet(name, out BlittableJsonReaderArray array) == false || array == null)
                return list.ToArray();

            foreach (object item in array)
            {
                if (item is BlittableJsonReaderObject bjro)
                {
                    list.Add(converter(bjro));
                    continue;
                }
                if (item is T t)
                {
                    list.Add(t);
                    continue;
                }

                object copy = item;

                if (item is LazyStringValue lsv && IsNumeric<T>())
                {
                    copy = new LazyNumberValue(lsv);
                }

                list.Add((T)Convert.ChangeType(copy, typeof(T)));
            }

            return list.ToArray();
        }

        private static bool IsNumeric<T>()
        {
            return typeof(T) == typeof(double) ||
                   typeof(T) == typeof(decimal) ||
                   typeof(T) == typeof(float) ||
                   typeof(T) == typeof(int) ||
                   typeof(T) == typeof(uint) ||
                   typeof(T) == typeof(long) ||
                   typeof(T) == typeof(ulong) ||
                   typeof(T) == typeof(short) ||
                   typeof(T) == typeof(ushort) ||
                   typeof(T) == typeof(byte) ||
                   typeof(T) == typeof(sbyte);
        }

        protected static bool TryGetTimeSpan(BlittableJsonReaderObject json, string propertyName, out TimeSpan timeSpan)
        {
            if (TryGetNullableTimeSpan(json, propertyName, out var nullableTimeSpan) == false)
            {
                timeSpan = default(TimeSpan);
                return false;
            }

            if (nullableTimeSpan.HasValue == false)
                throw new FormatException($"Could not convert 'null' to {typeof(TimeSpan).Name}");

            timeSpan = nullableTimeSpan.Value;
            return true;
        }

        protected static bool TryGetNullableTimeSpan(BlittableJsonReaderObject json, string propertyName, out TimeSpan? timeSpan)
        {
            if (json.TryGetMember(propertyName, out var value) == false || value == null)
            {
                timeSpan = null;
                return false;
            }

            if (value is LazyStringValue || value is LazyCompressedStringValue || value is string)
            {
                BlittableJsonReaderObject.ConvertType(value, out timeSpan);
                return true;
            }

            if (value is long l)
            {
                timeSpan = TimeSpan.FromMilliseconds(l);
                return true;
            }

            if (value is LazyNumberValue lnv)
            {
                timeSpan = TimeSpan.FromMilliseconds(lnv);
                return true;
            }

            throw new FormatException($"Could not convert {value.GetType().Name} ('{value}') to {typeof(TimeSpan).Name}");
        }

        protected static bool TryGetSize(BlittableJsonReaderObject json, string propertyName, out Size size)
        {
            if (TryGetNullableSize(json, propertyName, out var nullableSize) == false)
            {
                size = default;
                return false;
            }

            if (nullableSize.HasValue == false)
                throw new FormatException($"Could not convert 'null' to {typeof(Size).Name}");

            size = nullableSize.Value;
            return true;
        }

        protected static bool TryGetNullableSize(BlittableJsonReaderObject json, string propertyName, out Size? size)
        {
            if (json.TryGetMember(propertyName, out var value) == false || value == null)
            {
                size = null;
                return false;
            }

            if (value is long l)
            {
                size = new Size(l, SizeUnit.Bytes);
                return true;
            }

            if (value is LazyNumberValue lnv)
            {
                size = new Size(lnv, SizeUnit.Bytes);
                return true;
            }

            throw new FormatException($"Could not convert {value.GetType().Name} ('{value}') to {typeof(Size).Name}");
        }

        internal static StringComparer GetStringComparer(StringComparison stringComparison)
        {
            switch (stringComparison)
            {
                case StringComparison.CurrentCulture:
                    return StringComparer.CurrentCulture;

                case StringComparison.CurrentCultureIgnoreCase:
                    return StringComparer.CurrentCultureIgnoreCase;

                case StringComparison.InvariantCulture:
                    return StringComparer.InvariantCulture;

                case StringComparison.InvariantCultureIgnoreCase:
                    return StringComparer.InvariantCultureIgnoreCase;

                case StringComparison.Ordinal:
                    return StringComparer.Ordinal;

                case StringComparison.OrdinalIgnoreCase:
                    return StringComparer.OrdinalIgnoreCase;

                default:
                    throw new ArgumentOutOfRangeException(nameof(stringComparison));
            }
        }
    }
}

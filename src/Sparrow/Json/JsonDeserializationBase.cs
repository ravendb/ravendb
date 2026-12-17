using System;
using System.Collections.Generic;

namespace Sparrow.Json
{
    /// <summary>The helpers that the readers written by Raven.SourceGenerators for [BlittableJsonDeserializer] methods call.</summary>
    internal static class JsonDeserializationBase
    {
        internal static Dictionary<string, T> ToDictionaryOfPrimitive<T>(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
            where T : struct
        {
            var dic = new Dictionary<string, T>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            foreach (var propertyName in obj.GetPropertyNames())
            {
                object val;
                if (obj.TryGetMember(propertyName, out val))
                {
                    dic[propertyName] = (T)val;
                }
            }
            return dic;
        }

        internal static Dictionary<TK, TV> ToDictionary<TK, TV>(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute, Func<BlittableJsonReaderObject, TV> converter)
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

            foreach (var propertyName in obj.GetPropertyNames())
            {
                object val;
                if (obj.TryGetMember(propertyName, out val) == false)
                    continue;

                dynamic key;
                if (isStringKey)
                    key = propertyName;
                else
                    key = (TK)Convert.ChangeType(propertyName, typeof(TK));

                var typeOfValue = typeof(TV);
                if (typeOfValue.IsConstructedGenericType && typeOfValue.GetGenericTypeDefinition() == typeof(Dictionary<,>))
                {
                    // The routine built at runtime called ToDictionary here with three arguments instead of four, so this never worked,
                    // and the generator reports such a member instead of reading it.
                    ThrowNotSupportedDictionaryOfDictionaries(name);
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

        private static void ThrowNotSupportedDictionaryOfDictionaries(string propertyName)
        {
            throw new NotSupportedException($"Not supported dictionary of dictionaries, property name: {propertyName}");
        }

        /// <summary>Reads a type marked [CreateFromBlittableJson]: its own CreateFromBlittableJson method is passed as <paramref name="create"/>.</summary>
        internal static T CreateFromBlittableJsonOrDefault<T>(BlittableJsonReaderObject json, string name, Func<BlittableJsonReaderObject, T> create)
        {
            if (json.TryGet(name, out BlittableJsonReaderObject obj) == false || obj == null)
                return default;

            return create(obj);
        }

        /// <summary>The reader of a type with nothing to set on it, such as long, an enum or object.</summary>
        internal static T CreateEmpty<T>(BlittableJsonReaderObject json) where T : new() => new T();

        internal static Dictionary<string, TEnum> ToDictionaryOfEnum<TEnum>(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, TEnum>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            foreach (var propertyName in obj.GetPropertyNames())
            {
                string val;
                if (obj.TryGet(propertyName, out val))
                {
                    dic[propertyName] = (TEnum)Enum.Parse(typeof(TEnum), val, true);
                }
            }
            return dic;
        }

        internal static Dictionary<TKey, string> ToDictionaryOfPrimitiveKeys<TKey>(BlittableJsonReaderObject json, string name)
        {
            var dic = new Dictionary<TKey, string>();

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            var type = typeof(TKey);

            foreach (var propertyName in obj.GetPropertyNames())
            {
                object val;
                if (obj.TryGet(propertyName, out val))
                {
                    var key = (TKey)Convert.ChangeType(propertyName, type);
                    dic[key] = val?.ToString();
                }
            }
            return dic;
        }

        internal static Dictionary<TEnum, string> ToDictionaryOfEnumKeys<TEnum>(BlittableJsonReaderObject json, string name)
        {
            var dic = new Dictionary<TEnum, string>();

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            foreach (var propertyName in obj.GetPropertyNames())
            {
                object val;
                if (obj.TryGet(propertyName, out val))
                {
                    dic[(TEnum)Enum.Parse(typeof(TEnum), propertyName, true)] = val?.ToString();
                }
            }
            return dic;
        }

        internal static Dictionary<string, string> ToDictionaryOfString(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, string>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            foreach (var propertyName in obj.GetPropertyNames())
            {
                object val;
                if (obj.TryGet(propertyName, out val))
                {
                    dic[propertyName] = val?.ToString();
                }
            }
            return dic;
        }

        internal static Dictionary<TK, List<TV>> ToDictionaryOfList<TK, TV>(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute, Func<BlittableJsonReaderObject, TV> converter)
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
            foreach (var propertyName in obj.GetPropertyNames())
            {
                BlittableJsonReaderArray array;
                if (obj.TryGet(propertyName, out array))
                {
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
                    
                    var key = (TK)Convert.ChangeType(propertyName, type);
                    dic[key] = list;
                }
            }
            return dic;
        }

        internal static Dictionary<string, List<string>> ToDictionaryOfStringList(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, List<string>>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            foreach (var propertyName in obj.GetPropertyNames())
            {
                BlittableJsonReaderArray array;
                if (obj.TryGet(propertyName, out array))
                {
                    var list = new List<string>(array.Length);
                    foreach (object item in array)
                    {
                        list.Add(item?.ToString());
                    }
                    dic[propertyName] = list;
                }
            }
            return dic;
        }

        internal static Dictionary<string, string[]> ToDictionaryOfStringArray(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, string[]>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            foreach (var propertyName in obj.GetPropertyNames())
            {
                BlittableJsonReaderArray val;
                if (obj.TryGet(propertyName, out val))
                {
                    var array = new string[val.Length];
                    for (int i = 0; i < val.Length; i++)
                    {
                        array[i] = val[i]?.ToString();
                    }
                    dic[propertyName] = array;
                }
            }
            return dic;
        }

        internal static Dictionary<string, double[]> ToDictionaryOfDoubleArray(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, double[]>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            foreach (var propertyName in obj.GetPropertyNames())
            {
                BlittableJsonReaderArray val;
                if (obj.TryGet(propertyName, out val))
                {
                    var array = new double[val.Length];
                    for (int i = 0; i < val.Length; i++)
                    {
                        array[i] = Convert.ToDouble(val[i]);
                    }
                    dic[propertyName] = array;
                }
            }
            return dic;
        }

        internal static Dictionary<string, Dictionary<string, string[]>> ToDictionaryOfDictionaryOfStringArray(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, Dictionary<string, string[]>>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            foreach (var propertyName in obj.GetPropertyNames())
            {
                BlittableJsonReaderObject result;
                if (obj.TryGet(propertyName, out result))
                {
                    var prop = new Dictionary<string, string[]>();
                    dic[propertyName] = prop;
                    foreach (var innerPropName in result.GetPropertyNames())
                    {
                        BlittableJsonReaderArray val;
                        if (result.TryGet(innerPropName, out val))
                        {
                            var array = new string[val.Length];
                            for (int i = 0; i < val.Length; i++)
                            {
                                array[i] = val[i]?.ToString();
                            }
                            prop[innerPropName] = array;
                        }
                    }
                }
            }
            return dic;
        }

        internal static Dictionary<string, Dictionary<string, double[]>> ToDictionaryOfDictionaryOfDoubleArray(BlittableJsonReaderObject json, string name, JsonDeserializationStringDictionaryAttribute jsonDeserializationDictionaryAttribute)
        {
            var dic = new Dictionary<string, Dictionary<string, double[]>>(GetStringComparer(jsonDeserializationDictionaryAttribute?.StringComparison ?? StringComparison.OrdinalIgnoreCase));

            BlittableJsonReaderObject obj;
            //should a "null" exist in json? -> not sure that "null" can exist there
            if (json.TryGet(name, out obj) == false || obj == null)
                return dic;

            foreach (var propertyName in obj.GetPropertyNames())
            {
                BlittableJsonReaderObject result;
                if (obj.TryGet(propertyName, out result))
                {
                    var prop = new Dictionary<string, double[]>();
                    dic[propertyName] = prop;
                    foreach (var innerPropName in result.GetPropertyNames())
                    {
                        BlittableJsonReaderArray val;
                        if (result.TryGet(innerPropName, out val))
                        {
                            var array = new double[val.Length];
                            for (int i = 0; i < val.Length; i++)
                            {
                                array[i] = (double)val[i];
                            }
                            prop[innerPropName] = array;
                        }
                    }
                }
            }
            return dic;
        }
        
        internal static List<string[]> ToListOfStringArray(BlittableJsonReaderObject json, string name)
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


        internal static TCollection ToCollectionOfString<TCollection>(BlittableJsonReaderObject json, string name)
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

        internal static string[] ToArrayOfString(BlittableJsonReaderObject json, string name)
        {
            var collection = new List<string>();

            BlittableJsonReaderArray jsonArray;
            if (json.TryGet(name, out jsonArray) == false || jsonArray == null)
                return collection.ToArray();

            foreach (var value in jsonArray)
                collection.Add(value?.ToString());

            return collection.ToArray();
        }

        internal static double[] ToArrayOfDouble(BlittableJsonReaderObject json, string name)
        {
            var collection = new List<double>();

            BlittableJsonReaderArray jsonArray;
            if (json.TryGet(name, out jsonArray) == false || jsonArray == null)
                return collection.ToArray();

            foreach (var value in jsonArray)
                collection.Add(Convert.ToDouble(value));

            return collection.ToArray();
        }

        internal static T GetPrimitiveProperty<T>(BlittableJsonReaderObject json, string prop)
        {
            if (json.TryGet(prop, out T val) == false)
                ThrowInvalidPrimitiveCastException(prop, typeof(T).Name, json);

            return val;
        }

        private static void ThrowInvalidPrimitiveCastException(string prop, string type, BlittableJsonReaderObject json)
        {
            throw new InvalidCastException($"Failed to fetch property name = {prop} of type {type} from json with value : [{json}]");
        }

        internal static T ToObject<T>(BlittableJsonReaderObject json, string name, Func<BlittableJsonReaderObject, T> converter) where T : new()
        {
            if (json.TryGet(name, out BlittableJsonReaderObject obj) == false || obj == null)
            {
                return default(T);
            }

            return converter(obj);
        }

        internal static HashSet<T> ToHashSet<T>(BlittableJsonReaderObject json, string name, Func<BlittableJsonReaderObject, T> converter)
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

        internal static List<T> ToList<T>(BlittableJsonReaderObject json, string name, Func<BlittableJsonReaderObject, T> converter)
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

        internal static T[] ToArray<T>(BlittableJsonReaderObject json, string name, Func<BlittableJsonReaderObject, T> converter)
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

        internal static bool TryGetTimeSpan(BlittableJsonReaderObject json, string propertyName, out TimeSpan timeSpan)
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

        internal static bool TryGetNullableTimeSpan(BlittableJsonReaderObject json, string propertyName, out TimeSpan? timeSpan)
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

        internal static bool TryGetSize(BlittableJsonReaderObject json, string propertyName, out Size size)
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

        internal static bool TryGetNullableSize(BlittableJsonReaderObject json, string propertyName, out Size? size)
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

        private static StringComparer GetStringComparer(StringComparison stringComparison)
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

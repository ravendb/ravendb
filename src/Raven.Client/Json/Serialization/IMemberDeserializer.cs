using Sparrow.Json;

namespace Raven.Client.Json.Serialization
{
    internal interface IMemberDeserializer
    {
        bool TryDeserializeMember<T>(BlittableJsonReaderObject json, string propertyName, out T value);
    }
}

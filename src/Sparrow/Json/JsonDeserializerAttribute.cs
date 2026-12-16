using System;

namespace Sparrow.Json
{
    /// <summary>
    /// Marks a static partial method that reads an object from JSON. Raven.SourceGenerators writes its body,
    /// reading the JSON the same way the routine from <see cref="JsonDeserializationBase.GenerateJsonDeserializationRoutine{T}"/> does:
    /// <code>
    /// [JsonDeserializer]
    /// public static partial ConflictSolver ConflictSolver(BlittableJsonReaderObject json);
    /// </code>
    /// </summary>
    [AttributeUsage(AttributeTargets.Method, AllowMultiple = false, Inherited = false)]
    internal sealed class JsonDeserializerAttribute : Attribute
    {
    }
}

using System;

namespace Sparrow.Json
{
    /// <summary>
    /// Marks a static partial method that reads an object from JSON. Raven.SourceGenerators writes its body, reading the JSON
    /// the same way the routine JsonDeserializationBase used to build at runtime did (FastTests.Blittable.RuntimeJsonDeserializationRoutine):
    /// <code>
    /// [JsonDeserializer]
    /// public static partial ConflictSolver ConflictSolver(BlittableJsonReaderObject json);
    /// </code>
    /// A method that returns void sets the members of the object passed as its second parameter instead, which lets the caller
    /// create a more derived type. It does not call PostDeserialization: that is left to the caller.
    /// <code>
    /// [JsonDeserializer]
    /// private static partial void FillTimeSeriesEntry(BlittableJsonReaderObject json, TimeSeriesEntry entry);
    /// </code>
    /// </summary>
    [AttributeUsage(AttributeTargets.Method, AllowMultiple = false, Inherited = false)]
    internal sealed class JsonDeserializerAttribute : Attribute
    {
    }
}

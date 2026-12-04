using System;

namespace Sparrow.Json
{
    [AttributeUsage(AttributeTargets.Class, Inherited = false)]
    internal sealed class GenerateJsonDeserializersAttribute : Attribute
    {
    }
}

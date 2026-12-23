using System;
using System.Collections.Generic;
using System.IO;
using Sparrow.Exceptions;
using Sparrow.Json;
using Sparrow.Json.Parsing;
using Sparrow.Server.Json.Sync;

namespace Raven.Server.Documents.AI;

// JSON a provider parses to build the request (tool-call arguments, the output schema), kept for one conversation call so
// it's parsed once instead of on every model iteration. It lives in the conversation call's context, not the per-write one.
public sealed class ParsedJsonCache(JsonOperationContext context)
{
    private readonly Dictionary<string, (string Json, BlittableJsonReaderObject Parsed)> _toolArguments = new();
    private (string Json, BlittableJsonReaderObject Parsed) _schema;

    internal int ParseCount;

    // The stored JSON is compared too, so calls that share an id (even an empty one) never get each other's arguments.
    public BlittableJsonReaderObject GetOrParseToolArguments(string toolCallId, string arguments)
    {
        var key = toolCallId ?? string.Empty;
        if (_toolArguments.TryGetValue(key, out var cached) && cached.Json == arguments)
            return cached.Parsed;

        var parsed = Parse(arguments, $"the arguments of tool call '{key}'");
        _toolArguments[key] = (arguments, parsed);
        return parsed;
    }

    public BlittableJsonReaderObject GetOrParseSchema(string schema)
    {
        if (_schema.Parsed == null || _schema.Json != schema)
            _schema = (schema, Parse(schema, "the output schema"));

        return _schema.Parsed;
    }

    public static BlittableJsonReaderObject ParseObject(JsonOperationContext ctx, string json, string what = "the JSON")
    {
        // a tool without parameters sends no JSON
        if (string.IsNullOrWhiteSpace(json))
            return ctx.ReadObject(new DynamicJsonValue(), "empty/json");

        try
        {
            return ctx.Sync.ReadForMemory(json, "json");
        }
        catch (Exception e) when (e is InvalidDataException or InvalidStartOfObjectException or EndOfStreamException or InvalidOperationException)
        {
            // the parser reports a truncated JSON as an end of stream and an invalid escape char as InvalidOperationException
            const int maxLength = 500;
            // one char back when the cut lands inside a surrogate pair, so the message stays valid UTF-16
            var cut = json.Length <= maxLength ? json.Length : char.IsHighSurrogate(json[maxLength - 1]) ? maxLength - 1 : maxLength;
            var quoted = cut == json.Length ? json : json[..cut] + "...";

            throw new InvalidDataException($"Could not parse {what}: {quoted}", e);
        }
    }

    private BlittableJsonReaderObject Parse(string json, string what)
    {
        ParseCount++;
        return ParseObject(context, json, what);
    }
}

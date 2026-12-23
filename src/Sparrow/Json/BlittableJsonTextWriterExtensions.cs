using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Threading.Tasks;
using Sparrow.Json.Parsing;

namespace Sparrow.Json
{
    internal static class BlittableJsonTextWriterExtensions
    {
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteArray<TWriter, T>(this TWriter writer, JsonOperationContext context, string name, IEnumerable<T> items,
            Action<TWriter, JsonOperationContext, T> onWrite)
            where TWriter : IBlittableJsonTextWriter
        {
            writer.WritePropertyName(name);

            writer.WriteStartArray();
            var first = true;
            foreach (var item in items)
            {
                if (first == false)
                    writer.WriteComma();

                first = false;

                onWrite(writer, context, item);
            }

            writer.WriteEndArray();
        }
        
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteArrayValue<TWriter>(this TWriter writer, IEnumerable<string> items)
            where TWriter : IBlittableJsonTextWriter
        {
            writer.WriteStartArray();
            var first = true;
            foreach (var item in items)
            {
                if (first == false)
                    writer.WriteComma();

                first = false;

                writer.WriteString(item);
            }

            writer.WriteEndArray();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteArray<TWriter>(this TWriter writer, string name, Memory<double> items)
            where TWriter : IBlittableJsonTextWriter
        {
            writer.WritePropertyName(name);

            writer.WriteStartArray();
            for (int i = 0; i < items.Length; i++)
            {
                if (i > 0)
                    writer.WriteComma();
                writer.WriteDouble(items.Span[i]);
            }
            writer.WriteEndArray();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static async ValueTask WriteArrayAsync(this AsyncBlittableJsonTextWriter writer, string name, IEnumerable<ReadOnlyMemory<byte>> items)
        {
            writer.WritePropertyName(name);

            writer.WriteStartArray();
            var first = true;
            foreach (var item in items)
            {
                if (first == false)
                    writer.WriteComma();
                first = false;

                // written in slices, so a large item is flushed on the way instead of being buffered as a whole
                var remaining = item;
                while (remaining.IsEmpty == false)
                {
                    var size = Math.Min(remaining.Length, JsonOperationContext.MemoryBuffer.DefaultSize);
                    writer.WriteRawString(remaining.Span.Slice(0, size));
                    remaining = remaining.Slice(size);

                    // PERF: Check if MaybeFlushAsync completed synchronously to avoid async state machine
                    var flushTask = writer.MaybeFlushAsync();
                    if (flushTask.IsCompletedSuccessfully == false)
                        await flushTask.ConfigureAwait(false);
                }
            }

            writer.WriteEndArray();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteArray<TWriter>(this TWriter writer, string name, IEnumerable<LazyStringValue> items)
            where TWriter : IBlittableJsonTextWriter
        {
            writer.WritePropertyName(name);

            writer.WriteStartArray();
            var first = true;
            foreach (var item in items)
            {
                if (first == false)
                    writer.WriteComma();
                first = false;

                writer.WriteString(item);
            }
            writer.WriteEndArray();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteArray<TWriter>(this TWriter writer, string name, IEnumerable<string> items)
            where TWriter : IBlittableJsonTextWriter
        {
            writer.WritePropertyName(name);

            if (items == null)
            {
                writer.WriteNull();
                return;
            }

            writer.WriteStartArray();
            var first = true;
            foreach (var item in items)
            {
                if (first == false)
                    writer.WriteComma();
                first = false;

                writer.WriteString(item);
            }
            writer.WriteEndArray();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteArray<TWriter>(this TWriter writer, string name, IEnumerable<DynamicJsonValue> items, JsonOperationContext context)
            where TWriter : IBlittableJsonTextWriter
        {
            writer.WritePropertyName(name);

            writer.WriteStartArray();
            var first = true;
            foreach (var item in items)
            {
                if (first == false)
                    writer.WriteComma();
                first = false;

                context.Write(writer, item);
            }
            writer.WriteEndArray();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteArray<TWriter>(this TWriter writer, string name, IEnumerable<BlittableJsonReaderObject> items)
            where TWriter : IBlittableJsonTextWriter
        {
            writer.WritePropertyName(name);

            writer.WriteStartArray();
            var first = true;
            foreach (var item in items)
            {
                if (first == false)
                    writer.WriteComma();
                first = false;

                writer.WriteObject(item);
            }
            writer.WriteEndArray();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static async ValueTask WriteArrayAsync(this AsyncBlittableJsonTextWriter writer, string name, IEnumerable<BlittableJsonReaderObject> items)
        {
            writer.WritePropertyName(name);

            writer.WriteStartArray();
            var first = true;
            foreach (var item in items)
            {
                if (first == false)
                    writer.WriteComma();
                first = false;

                writer.WriteObject(item);
                
                // PERF: Check if flush completed synchronously to avoid async state machine
                var flushTask = writer.MaybeFlushAsync();
                if (flushTask.IsCompletedSuccessfully == false)
                    await flushTask.ConfigureAwait(false);
            }
            writer.WriteEndArray();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static async ValueTask WriteArrayAsync(this AsyncBlittableJsonTextWriter writer, string name, IAsyncEnumerable<BlittableJsonReaderObject> items)
        {
            writer.WritePropertyName(name);

            writer.WriteStartArray();
            var first = true;
            await foreach (var item in items)
            {
                if (first == false)
                    writer.WriteComma();
                first = false;

                writer.WriteObject(item);
                
                // PERF: Check if flush completed synchronously to avoid async state machine
                var flushTask = writer.MaybeFlushAsync();
                if (flushTask.IsCompletedSuccessfully == false)
                    await flushTask.ConfigureAwait(false);
            }
            writer.WriteEndArray();
        }

        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void WriteArray<TWriter>(this TWriter writer, string name, IEnumerable<long> items)
            where TWriter : IBlittableJsonTextWriter
        {
            writer.WritePropertyName(name);

            writer.WriteStartArray();
            var first = true;
            foreach (var item in items)
            {
                if (first == false)
                    writer.WriteComma();
                first = false;

                writer.WriteInteger(item);
            }
            writer.WriteEndArray();
        }
    }
}

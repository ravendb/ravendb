using System;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;

namespace Raven.Client.Json.Serialization.SystemTextJson.Internal.Converters
{
    internal static class IntegralNumberConverters
    {
        public static readonly JsonConverter[] All =
        [
            new Int32Converter(),
            new Int64Converter(),
            new Int16Converter(),
            new ByteConverter(),
            new SByteConverter(),
            new UInt32Converter(),
            new UInt64Converter(),
            new UInt16Converter()
        ];

        private static decimal ReadWhole(ref Utf8JsonReader reader)
        {
            decimal value;
            if (reader.TokenType == JsonTokenType.String)
                value = decimal.Parse(reader.GetString(), NumberStyles.Float, CultureInfo.InvariantCulture);
            else if (reader.TryGetDecimal(out value) == false)
                value = (decimal)reader.GetDouble();

            if (decimal.Truncate(value) != value)
                throw new JsonException($"Could not read the number '{value.ToString(CultureInfo.InvariantCulture)}' as an integer because it has a fractional part.");

            return value;
        }

        private sealed class Int32Converter : JsonConverter<int>
        {
            public override int Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                reader.TokenType == JsonTokenType.Number && reader.TryGetInt32(out int value) ? value : (int)ReadWhole(ref reader);

            public override void Write(Utf8JsonWriter writer, int value, JsonSerializerOptions options) => writer.WriteNumberValue(value);

            public override int ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                JsonMetadataServices.Int32Converter.ReadAsPropertyName(ref reader, typeToConvert, options);

            public override void WriteAsPropertyName(Utf8JsonWriter writer, int value, JsonSerializerOptions options) =>
                JsonMetadataServices.Int32Converter.WriteAsPropertyName(writer, value, options);
        }

        private sealed class Int64Converter : JsonConverter<long>
        {
            public override long Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                reader.TokenType == JsonTokenType.Number && reader.TryGetInt64(out long value) ? value : (long)ReadWhole(ref reader);

            public override void Write(Utf8JsonWriter writer, long value, JsonSerializerOptions options) => writer.WriteNumberValue(value);

            public override long ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                JsonMetadataServices.Int64Converter.ReadAsPropertyName(ref reader, typeToConvert, options);

            public override void WriteAsPropertyName(Utf8JsonWriter writer, long value, JsonSerializerOptions options) =>
                JsonMetadataServices.Int64Converter.WriteAsPropertyName(writer, value, options);
        }

        private sealed class Int16Converter : JsonConverter<short>
        {
            public override short Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                reader.TokenType == JsonTokenType.Number && reader.TryGetInt16(out short value) ? value : (short)ReadWhole(ref reader);

            public override void Write(Utf8JsonWriter writer, short value, JsonSerializerOptions options) => writer.WriteNumberValue(value);

            public override short ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                JsonMetadataServices.Int16Converter.ReadAsPropertyName(ref reader, typeToConvert, options);

            public override void WriteAsPropertyName(Utf8JsonWriter writer, short value, JsonSerializerOptions options) =>
                JsonMetadataServices.Int16Converter.WriteAsPropertyName(writer, value, options);
        }

        private sealed class ByteConverter : JsonConverter<byte>
        {
            public override byte Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                reader.TokenType == JsonTokenType.Number && reader.TryGetByte(out byte value) ? value : (byte)ReadWhole(ref reader);

            public override void Write(Utf8JsonWriter writer, byte value, JsonSerializerOptions options) => writer.WriteNumberValue(value);

            public override byte ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                JsonMetadataServices.ByteConverter.ReadAsPropertyName(ref reader, typeToConvert, options);

            public override void WriteAsPropertyName(Utf8JsonWriter writer, byte value, JsonSerializerOptions options) =>
                JsonMetadataServices.ByteConverter.WriteAsPropertyName(writer, value, options);
        }

        private sealed class SByteConverter : JsonConverter<sbyte>
        {
            public override sbyte Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                reader.TokenType == JsonTokenType.Number && reader.TryGetSByte(out sbyte value) ? value : (sbyte)ReadWhole(ref reader);

            public override void Write(Utf8JsonWriter writer, sbyte value, JsonSerializerOptions options) => writer.WriteNumberValue(value);

            public override sbyte ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                JsonMetadataServices.SByteConverter.ReadAsPropertyName(ref reader, typeToConvert, options);

            public override void WriteAsPropertyName(Utf8JsonWriter writer, sbyte value, JsonSerializerOptions options) =>
                JsonMetadataServices.SByteConverter.WriteAsPropertyName(writer, value, options);
        }

        private sealed class UInt32Converter : JsonConverter<uint>
        {
            public override uint Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                reader.TokenType == JsonTokenType.Number && reader.TryGetUInt32(out uint value) ? value : (uint)ReadWhole(ref reader);

            public override void Write(Utf8JsonWriter writer, uint value, JsonSerializerOptions options) => writer.WriteNumberValue(value);

            public override uint ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                JsonMetadataServices.UInt32Converter.ReadAsPropertyName(ref reader, typeToConvert, options);

            public override void WriteAsPropertyName(Utf8JsonWriter writer, uint value, JsonSerializerOptions options) =>
                JsonMetadataServices.UInt32Converter.WriteAsPropertyName(writer, value, options);
        }

        private sealed class UInt64Converter : JsonConverter<ulong>
        {
            public override ulong Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                reader.TokenType == JsonTokenType.Number && reader.TryGetUInt64(out ulong value) ? value : (ulong)ReadWhole(ref reader);

            public override void Write(Utf8JsonWriter writer, ulong value, JsonSerializerOptions options) => writer.WriteNumberValue(value);

            public override ulong ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                JsonMetadataServices.UInt64Converter.ReadAsPropertyName(ref reader, typeToConvert, options);

            public override void WriteAsPropertyName(Utf8JsonWriter writer, ulong value, JsonSerializerOptions options) =>
                JsonMetadataServices.UInt64Converter.WriteAsPropertyName(writer, value, options);
        }

        private sealed class UInt16Converter : JsonConverter<ushort>
        {
            public override ushort Read(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                reader.TokenType == JsonTokenType.Number && reader.TryGetUInt16(out ushort value) ? value : (ushort)ReadWhole(ref reader);

            public override void Write(Utf8JsonWriter writer, ushort value, JsonSerializerOptions options) => writer.WriteNumberValue(value);

            public override ushort ReadAsPropertyName(ref Utf8JsonReader reader, Type typeToConvert, JsonSerializerOptions options) =>
                JsonMetadataServices.UInt16Converter.ReadAsPropertyName(ref reader, typeToConvert, options);

            public override void WriteAsPropertyName(Utf8JsonWriter writer, ushort value, JsonSerializerOptions options) =>
                JsonMetadataServices.UInt16Converter.WriteAsPropertyName(writer, value, options);
        }
    }
}

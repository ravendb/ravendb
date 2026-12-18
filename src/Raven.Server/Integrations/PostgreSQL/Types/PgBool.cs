using System;
using Raven.Server.Integrations.PostgreSQL.Messages;

namespace Raven.Server.Integrations.PostgreSQL.Types
{
    public sealed class PgBool : PgType
    {
        public static readonly PgBool Default = new();
        public override int Oid => PgTypeOIDs.Bool;
        public override short Size => sizeof(byte);
        public override int TypeModifier => -1;
        
        public static byte[] TrueBuffer = { 1 }, FalseBuffer = { 0 };

        public override ReadOnlyMemory<byte> ToBytes(object value, PgFormat formatCode)
        {
            if (formatCode == PgFormat.Text)
            {
                return (bool)value ? Utf8GetBytes("t") : Utf8GetBytes("f");
            }

            return (bool)value ? TrueBuffer : FalseBuffer;
        }

        public override object FromBytes(byte[] buffer, PgFormat formatCode)
        {
            if (formatCode == PgFormat.Text)
            {
                return FromString(Utf8GetString(buffer));
            }

            return buffer.Length == 1 && buffer[0] != 0;
        }

        public override object FromString(string value)
        {
            return value.Trim().ToLowerInvariant() is "t" or "true" or "y" or "yes" or "on" or "1";
        }
    }
}

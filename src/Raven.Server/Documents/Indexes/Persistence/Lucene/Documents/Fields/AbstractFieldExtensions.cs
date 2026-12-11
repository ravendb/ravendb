using System.Runtime.CompilerServices;
using Lucene.Net.Documents;

namespace Raven.Server.Documents.Indexes.Persistence.Lucene.Documents.Fields
{
    internal static class AbstractFieldExtensions
    {
        /// <summary>
        /// Sets the boost and norms of a field to their defaults (a boosted value sets them for its fields only).
        /// Field instances are cached and reused in the next documents, so a reused field must be reset as well, or it keeps the boost of the previous document.
        /// </summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public static void ResetBoost(this AbstractField field)
        {
            field.Boost = 1;
            field.OmitNorms = true;
        }
    }
}

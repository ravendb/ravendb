using System;

namespace Voron.Data.RawData
{
    [Flags]
    public enum RawDataPageFlags : byte
    {
        None = 0,
        Header = 1,
        Small = 2,
        Large = 4,
        /// <summary>
        /// A small data page whose ids name slots, not positions: an entry can move inside its page and keep its id.
        /// </summary>
        Indirect = 8,
    }
}

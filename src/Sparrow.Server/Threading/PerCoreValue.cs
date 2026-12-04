using System;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading;
using Sparrow.Binary;

namespace Sparrow.Server.Threading;

/// <summary>
/// How a <see cref="PerCoreValue{TOp}"/> applies a value to the slot of a core, and combines the slots into its value.
/// </summary>
public interface IPerCoreOp
{
    void Apply(ref long slot, long value);

    long Combine(long a, long b);
}

public struct PerCoreSum : IPerCoreOp
{
    public void Apply(ref long slot, long value) => Interlocked.Add(ref slot, value);

    public long Combine(long a, long b) => a + b;
}

public struct PerCoreMax : IPerCoreOp
{
    public void Apply(ref long slot, long value)
    {
        // racy on purpose, a preempted thread may store a slightly older value, harmless for a coarse time
        // PERF: the value usually didn't change since the last time (a time in milliseconds), so we skip writing to the cache line
        if (value > slot)
            slot = value;
    }

    public long Combine(long a, long b) => Math.Max(a, b);
}

/// <summary>
/// A value that many threads update and few threads read, each core updates its own cache line and <see cref="Value"/>
/// combines them. A cache line has <see cref="SlotsPerCacheLine"/> slots, so that many values can share the cache lines,
/// see <see cref="CreateShared{TOther}"/>.
/// </summary>
public sealed class PerCoreValue<TOp> where TOp : struct, IPerCoreOp
{
    private const int CacheLine = 64;

    /// <summary>
    /// How many values can share the cache lines, each one with its own slot in the line of every core.
    /// </summary>
    public const int SlotsPerCacheLine = CacheLine / sizeof(long);

    // a cache line per core, aligned, so a line holds the slot of one core and nothing else. Pinned, the pinned object heap
    // never moves an object, so the alignment computed when it was allocated holds. Bytes, as on 32 bits the data of a long
    // array may start 4 bytes off an 8 bytes boundary, where no number of longs would reach a 64 bytes boundary.
    private readonly byte[] _lines;
    private readonly int _mask;

    // the slot of this value in the line of core 0, in the line of core c it is c * CacheLine further. At the start of the
    // aligned line for a new value, a slot further for each value shared after it. PERF: unsigned, so that the offset of
    // the slot of a core widens to 64 bits for free instead of with a sign extension on the way to its address, and 32 bits,
    // so that it fits next to _mask and the object stays 32 bytes.
    private readonly uint _firstLine;

    public PerCoreValue(long initialValue = 0)
    {
        int count = Bits.PowerOf2(Environment.ProcessorCount);
        _mask = count - 1;

        // A line more, so that count aligned lines fit after the first aligned address
        _lines = GC.AllocateArray<byte>((count + 1) * CacheLine, pinned: true);
        _firstLine = FirstAlignedLine(_lines);
        Reset(initialValue);
    }

    private PerCoreValue(byte[] lines, int mask, uint firstLine, long initialValue)
    {
        _lines = lines;
        _mask = mask;
        _firstLine = firstLine;
        Reset(initialValue);
    }

    /// <summary>
    /// Creates a new instance in a thread-safe manner that reuses the underlying memory.
    /// This allows to pack the per-core-value in a more dense way which should lead to less CPU caches lines occupied.
    /// It also does not care about the order as the counter is shared between all the instances.
    /// </summary>
    /// <remarks>
    /// Up to <see cref="SlotsPerCacheLine"/> values cost the cache lines of one, and a core that updates several of them touches one line.
    /// A read of <see cref="Value"/> pulls in the lines that the other values are being updated in, so share them between values that are updated
    /// together and read rarely. It can be called on any of the values that share the lines, also concurrently, each call takes a slot of its own.
    /// </remarks>
    /// <exception cref="InvalidOperationException">All the slots of the lines are taken.</exception>
    public PerCoreValue<TOther> CreateShared<TOther>(long initialValue = 0) where TOther : struct, IPerCoreOp
    {
        // The value that created the lines has slot 0, the shared ones are counted in the last 4 bytes of the array, past the line of the last core.
        Debug.Assert(FirstAlignedLine(_lines) + (uint)(_mask + 1) * CacheLine <= (uint)_lines.Length - sizeof(uint));

        ref uint sharedCount = ref Unsafe.As<byte, uint>(ref Unsafe.Add(ref MemoryMarshal.GetArrayDataReference(_lines), _lines.Length - sizeof(uint)));
        uint slot = Interlocked.Increment(ref sharedCount);

        // The slots past the line would be in the line of the next core
        if (slot >= SlotsPerCacheLine)
            throw new InvalidOperationException($"All the {SlotsPerCacheLine} slots of the cache lines are taken.");

        return new PerCoreValue<TOther>(_lines, _mask, FirstAlignedLine(_lines) + slot * sizeof(long), initialValue);
    }

    /// <summary>
    /// Applies the value to the slot of the current core. The returned <see cref="Slot"/> applies to the same slot later,
    /// even from another core (e.g. -1 to undo +1).
    /// </summary>
    public Slot Apply(long value)
    {
        int core = Thread.GetCurrentProcessorId() & _mask;
        default(TOp).Apply(ref SlotOf(core), value);
        return new Slot(this, core);
    }

    // The loops below take the slot of core 0 and the mask once, as the JIT doesn't hoist field loads out of a loop with
    // volatile reads or writes through a ref, and move the slot a line at a time. They move it only to a slot they use,
    // never past the line of the last core, where it could point past the end of the array.

    public long Value
    {
        get
        {
            ref long slot = ref SlotOf(0);
            int mask = _mask;

            long value = Volatile.Read(ref slot);
            for (int core = 1; core <= mask; core++)
            {
                slot = ref Unsafe.Add(ref slot, SlotsPerCacheLine);
                value = default(TOp).Combine(value, Volatile.Read(ref slot));
            }

            return value;
        }
    }

    /// <summary>
    /// True when every slot is 0. It stops at the first slot that isn't, so it is cheaper than <see cref="Value"/> while the
    /// slots are being updated, and for a sum whose slots are never negative it is the same as a value of 0.
    /// </summary>
    public bool IsZero
    {
        get
        {
            ref long slot = ref SlotOf(0);
            int mask = _mask;

            if (Volatile.Read(ref slot) != 0)
                return false;

            for (int core = 1; core <= mask; core++)
            {
                slot = ref Unsafe.Add(ref slot, SlotsPerCacheLine);
                if (Volatile.Read(ref slot) != 0)
                    return false;
            }

            return true;
        }
    }

    /// <summary>
    /// Sets every slot. A concurrent <see cref="Apply"/> may still win over it.
    /// </summary>
    public void Reset(long value)
    {
        ref long slot = ref SlotOf(0);
        int mask = _mask;

        Volatile.Write(ref slot, value);
        for (int core = 1; core <= mask; core++)
        {
            slot = ref Unsafe.Add(ref slot, SlotsPerCacheLine);
            Volatile.Write(ref slot, value);
        }
    }

    // The slot of the core, in its line. Internal for the tests to check the layout.
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal ref long SlotOf(int core)
    {
        Debug.Assert((uint)core <= (uint)_mask);
        Debug.Assert(_firstLine + (uint)core * CacheLine + sizeof(long) <= (uint)_lines.Length);

        // no bounds check, the lines of all the cores are within the array by construction. Unsigned, so the offset widens
        // to a nuint for free, the 32 bits add has already cleared the upper half of the register.
        return ref Unsafe.As<byte, long>(ref Unsafe.AddByteOffset(ref MemoryMarshal.GetArrayDataReference(_lines), (nuint)(_firstLine + (uint)core * CacheLine)));
    }

    private static unsafe uint FirstAlignedLine(byte[] lines)
    {
        // the array is pinned, so its address never changes
        nuint address = (nuint)Unsafe.AsPointer(ref MemoryMarshal.GetArrayDataReference(lines));
        return (uint)((CacheLine - (address & (CacheLine - 1))) & (CacheLine - 1));
    }

    public readonly struct Slot
    {
        private readonly PerCoreValue<TOp> _owner;
        private readonly int _core;

        /// <summary>
        /// The slot of the core, to apply to as if from that core.
        /// </summary>
        public Slot(PerCoreValue<TOp> owner, int core)
        {
            _owner = owner;

            // the slots aren't bounds checked, so a core past the last one wraps around
            _core = core & owner._mask;
        }

        public void Apply(long value) => default(TOp).Apply(ref _owner.SlotOf(_core), value);
    }
}

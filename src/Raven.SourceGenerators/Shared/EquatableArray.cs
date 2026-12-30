using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;

namespace Raven.SourceGenerators.Shared;

/// <summary>
/// An array compared by its elements. Incremental generator models must compare equal when their content does,
/// so the pipeline can skip work; <see cref="System.Collections.Immutable.ImmutableArray{T}"/> compares by reference.
/// </summary>
internal readonly struct EquatableArray<T>(T[] items) : IEquatable<EquatableArray<T>>, IReadOnlyList<T>
    where T : IEquatable<T>
{
    private readonly T[]? _items = items;

    public static EquatableArray<T> Empty => new([]);

    public int Count => _items?.Length ?? 0;

    public T this[int index] => _items![index];

    public bool Equals(EquatableArray<T> other)
    {
        T[] left = _items ?? [];
        if (left == null) throw new ArgumentNullException(nameof(left));
        T[] right = other._items ?? [];
        if (left.Length != right.Length)
            return false;

        for (int i = 0; i < left.Length; i++)
        {
            if (EqualityComparer<T>.Default.Equals(left[i], right[i]) == false)
                return false;
        }

        return true;
    }

    public override bool Equals(object? obj) => obj is EquatableArray<T> other && Equals(other);

    public override int GetHashCode()
    {
        int hash = 17;
        if (_items != null)
        {
            foreach (T item in _items)
                hash = unchecked(hash * 31 + (item?.GetHashCode() ?? 0));
        }

        return hash;
    }

    public IEnumerator<T> GetEnumerator() => ((IEnumerable<T>)(_items ?? Array.Empty<T>())).GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();
}

internal static class EquatableArray
{
    public static EquatableArray<T> From<T>(IEnumerable<T> items)
        where T : IEquatable<T>
    {
        return new EquatableArray<T>(items.ToArray());
    }
}

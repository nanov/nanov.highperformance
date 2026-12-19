namespace Nanov.HighPerformance.Actors.Internal;

using System.Runtime.CompilerServices;

/// <summary>Where a key's messages go, as the sender tracks it.</summary>
internal struct Route {
	internal int SlotPlusOne; // 0 = empty table entry; the state slot is SlotPlusOne - 1
	public int Worker; // -1 until first placed
	public int End; // the worker's sent count right after this key's last envelope

	public int Slot {
		readonly get => SlotPlusOne - 1;
		set => SlotPlusOne = value + 1;
	}
}

/// <summary>
///   The sender's key → <see cref="Route" /> map: open addressing with linear probing over one flat entry
///   array (for an int key, 16 B per entry, four per cache line), so a lookup is usually one cache miss —
///   <see cref="Dictionary{TKey, TValue}" /> takes two (bucket array, then entry array). Fibonacci hashing
///   picks the home index, so sequential keys spread. Removal shifts the rest of the run back instead of
///   leaving tombstones, so unloading keys never clogs the table. Load factor at most 1/2.
///   <para>
///     Single-threaded: only the sender touches it. Growing doubles and reinserts (a pause on the sender
///     only; size it up front to avoid it). A ref returned by <see cref="GetOrAdd" /> or
///     <see cref="Find" /> is valid until the next <see cref="GetOrAdd" /> that adds or
///     <see cref="Remove" />.
///   </para>
/// </summary>
internal sealed class RouteTable<TKey> where TKey : notnull, IEquatable<TKey> {
	private struct Entry {
		public TKey Key;
		public Route Route;
	}

	private const int Reserved = int.MinValue; // a new entry's slot until the caller sets it

	private Entry[] _entries;
	private int _shift; // 32 - log2(capacity)
	private int _count;

	public RouteTable(int expected = 0) {
		var capacity = (int)System.Numerics.BitOperations.RoundUpToPowerOf2((uint)Math.Max(16, expected * 2));
		_entries = new Entry[capacity];
		_shift = 32 - System.Numerics.BitOperations.Log2((uint)capacity);
	}

	public int Count => _count;

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	private int Home(TKey key) => (int)(((uint)key.GetHashCode() * 0x9E3779B9u) >> _shift);

	/// <summary>
	///   The route of <paramref name="key" />, adding one if new (Worker −1, End 0, slot unset: the caller
	///   assigns <see cref="Route.Slot" />).
	/// </summary>
	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public ref Route GetOrAdd(TKey key, out bool exists) {
		var entries = _entries;
		var mask = entries.Length - 1;
		for (var i = Home(key);; i = (i + 1) & mask) {
			ref var entry = ref entries[i];
			if (entry.Route.SlotPlusOne == 0) {
				if (_count + 1 > entries.Length >> 1) return ref AddAfterGrow(key, out exists);
				entry.Key = key;
				entry.Route.SlotPlusOne = Reserved; // occupied; the caller sets the real slot
				entry.Route.Worker = -1;
				_count++;
				exists = false;
				return ref entry.Route;
			}

			if (entry.Key.Equals(key)) {
				exists = true;
				return ref entry.Route;
			}
		}
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	private ref Route AddAfterGrow(TKey key, out bool exists) {
		Grow();
		return ref GetOrAdd(key, out exists);
	}

	/// <summary>The route of <paramref name="key" />, or a null ref if the key is unknown.</summary>
	public ref Route Find(TKey key) {
		var entries = _entries;
		var mask = entries.Length - 1;
		for (var i = Home(key);; i = (i + 1) & mask) {
			ref var entry = ref entries[i];
			if (entry.Route.SlotPlusOne == 0) return ref Unsafe.NullRef<Route>();
			if (entry.Key.Equals(key)) return ref entry.Route;
		}
	}

	/// <summary>Remove <paramref name="key" />; false if it was not there.</summary>
	public bool Remove(TKey key) {
		var entries = _entries;
		var mask = entries.Length - 1;
		var i = Home(key);
		while (true) {
			if (entries[i].Route.SlotPlusOne == 0) return false;
			if (entries[i].Key.Equals(key)) break;
			i = (i + 1) & mask;
		}

		// Backward-shift deletion: pull later entries of the run into the hole when the hole lies on their
		// probe path (between their home and their position, cyclically), so every key stays reachable.
		var hole = i;
		for (var j = (hole + 1) & mask; entries[j].Route.SlotPlusOne != 0; j = (j + 1) & mask) {
			var home = Home(entries[j].Key);
			if (((j - home) & mask) >= ((j - hole) & mask)) {
				entries[hole] = entries[j];
				hole = j;
			}
		}

		entries[hole] = default;
		_count--;
		return true;
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	private void Grow() {
		var old = _entries;
		_entries = new Entry[old.Length * 2];
		_shift--;
		var mask = _entries.Length - 1;
		foreach (ref var entry in old.AsSpan()) {
			if (entry.Route.SlotPlusOne == 0) continue;
			var i = Home(entry.Key);
			while (_entries[i].Route.SlotPlusOne != 0) i = (i + 1) & mask;
			_entries[i] = entry;
		}
	}
}

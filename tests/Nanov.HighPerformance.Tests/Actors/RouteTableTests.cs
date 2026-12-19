namespace Nanov.HighPerformance.Tests.Actors;

using System.Runtime.CompilerServices;
using Nanov.HighPerformance.Actors.Internal;
using NUnit.Framework;

public class RouteTableTests {
	// A key whose hash collides in groups of Bucket, so probe runs get long and wrap around the array end.
	private readonly record struct Clumped(int Id) {
		public const int Bucket = 8;
		public override int GetHashCode() => Id / Bucket;
	}

	// Random adds, updates and removes, checked against Dictionary as the model after every step that
	// changes the table, plus a full sweep at the end: every live key found with its value, every removed
	// key gone. Starts tiny so it grows several times.
	private static void MatchesDictionary<TKey>(Func<int, TKey> keyOf, int keySpace, int seed)
		where TKey : notnull, IEquatable<TKey> {
		var table = new RouteTable<TKey>();
		var model = new Dictionary<TKey, int>();
		var rng = new Random(seed);
		for (var step = 0; step < 200_000; step++) {
			var key = keyOf(rng.Next(keySpace));
			if (rng.Next(3) == 0) {
				Assert.That(table.Remove(key), Is.EqualTo(model.Remove(key)), $"remove at step {step}");
				continue;
			}

			ref var route = ref table.GetOrAdd(key, out var exists);
			Assert.That(exists, Is.EqualTo(model.ContainsKey(key)), $"exists at step {step}");
			if (!exists) {
				Assert.That(route.Worker, Is.EqualTo(-1));
				route.Slot = 0;
			}

			route.End = step;
			model[key] = step;
			Assert.That(table.Count, Is.EqualTo(model.Count));
		}

		for (var id = 0; id < keySpace; id++) {
			var key = keyOf(id);
			ref var route = ref table.Find(key);
			if (model.TryGetValue(key, out var end)) {
				Assert.That(Unsafe.IsNullRef(ref route), Is.False, $"key {id} lost");
				Assert.That(route.End, Is.EqualTo(end), $"key {id}");
			} else {
				Assert.That(Unsafe.IsNullRef(ref route), Is.True, $"key {id} should be gone");
			}
		}
	}

	[TestCase(1)]
	[TestCase(2)]
	public void Int_Keys_Match_A_Dictionary(int seed) => MatchesDictionary(static id => id, 5000, seed);

	[TestCase(1)]
	[TestCase(2)]
	public void Colliding_Keys_Match_A_Dictionary(int seed) =>
		MatchesDictionary(static id => new Clumped(id), 2000, seed);

	[Test]
	public void Sequential_Keys_Grow_And_Stay_Reachable() {
		var table = new RouteTable<int>();
		for (var key = 0; key < 100_000; key++) {
			ref var route = ref table.GetOrAdd(key, out var exists);
			Assert.That(exists, Is.False);
			route.Slot = key;
		}

		for (var key = 0; key < 100_000; key++)
			Assert.That(table.Find(key).Slot, Is.EqualTo(key));
		Assert.That(table.Count, Is.EqualTo(100_000));
	}

	// A new entry counts as occupied before its slot is set: adding the next key must not reuse it.
	[Test]
	public void A_New_Entry_Is_Occupied_Before_Its_Slot_Is_Set() {
		var table = new RouteTable<Clumped>();
		table.GetOrAdd(new Clumped(0), out _); // slot left unset
		ref var second = ref table.GetOrAdd(new Clumped(1), out var exists); // same home index
		Assert.That(exists, Is.False);
		second.Slot = 1;
		Assert.That(Unsafe.IsNullRef(ref table.Find(new Clumped(0))), Is.False);
		Assert.That(table.Count, Is.EqualTo(2));
	}
}

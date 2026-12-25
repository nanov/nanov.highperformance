namespace Nanov.HighPerformance.Benchmarks;

using System.Diagnostics;
using System.Runtime;
using Nanov.HighPerformance.Actors;

// ================================================================================================
//  Not a BenchmarkDotNet benchmark: a diagnostic run that answers WHY workers sit idle, and what a
//  mailbox (ring) size costs.
//    • Messages are what production sends: a reference type, ~1 KB, allocated per record (deserialization
//      can't target a reused object). The ring holds references; ring capacity bounds the messages alive.
//    • The sender tells as fast as it can (always ahead of the workers).
//    • The sender batches like the Kafka adapter: Flush every 32 × workers records.
//    • Spread of work (busiest / average), busy share (messages × handler cost / wall time), and GC
//      collections per generation per 1M messages: a deep queue lets messages survive gen0.
//  Run: dotnet run -c Release --project benchmarks/Nanov.HighPerformance.Benchmarks -- --probe [workers…]
//  Server GC: DOTNET_gcServer=1 in the environment.
// ================================================================================================

/// <summary>A production-shaped message: a reference type of about 1 KB.</summary>
public sealed class ProbeRecord {
	public long Amount = 1; // a merging actor folds counts in here
	public readonly byte[] Payload = new byte[1000];
}

/// <summary>The probes' actors expose the counters they record handled messages into.</summary>
public interface IProbeActor {
	ProbeCounters Counters { get; }
}

public readonly struct ProbeActor : IActor<int, ProbeRecord, AccountState>, IProbeActor {
	[ThreadStatic] private static long[]? t_count; // one counter per worker thread

	private readonly ProbeCounters _counters;
	private readonly int _spin;

	public ProbeActor(ProbeCounters counters, int spin) {
		_counters = counters;
		_spin = spin;
	}

	public ProbeCounters Counters => _counters;

	public void Load(int key, out AccountState state) => state = new();
	public void Save(int key, in AccountState state) { }
	public void Unload(int key, ref AccountState state) { }

	public void Receive(int key, ref AccountState state, in ProbeRecord msg) {
		if (_spin != 0) Thread.SpinWait(_spin);
		state.Total += msg.Amount + msg.Payload[0];
		var count = t_count ??= _counters.Register();
		count[0] += msg.Amount; // messages, including those merged into this one
	}

	public void OnError(int key, Exception error) { }
}

/// <summary><see cref="ProbeActor" /> that merges: a worker sums an actor's held-back messages into one.</summary>
public readonly struct MergingProbeActor : IActor<int, ProbeRecord, AccountState>, IProbeActor {
	private readonly ProbeActor _inner;

	public MergingProbeActor(ProbeActor inner) => _inner = inner;

	public ProbeCounters Counters => _inner.Counters;

	public static bool Merges => true;

	public static bool TryMerge(int key, ref ProbeRecord pending, in ProbeRecord next) {
		pending.Amount += next.Amount;
		return true;
	}

	public void Load(int key, out AccountState state) => _inner.Load(key, out state);
	public void Save(int key, in AccountState state) => _inner.Save(key, in state);
	public void Unload(int key, ref AccountState state) => _inner.Unload(key, ref state);
	public void Receive(int key, ref AccountState state, in ProbeRecord msg) => _inner.Receive(key, ref state, in msg);
	public void OnError(int key, Exception error) => _inner.OnError(key, error);
}

/// <summary>Per-thread message counters, each on its own cache line, registered on first use.</summary>
public sealed class ProbeCounters {
	private readonly List<long[]> _counters = new();

	public long[] Register() {
		var counter = new long[16]; // 128 B: no false sharing between workers' counters
		lock (_counters) _counters.Add(counter);
		return counter;
	}

	public long[] Snapshot() {
		lock (_counters) {
			var result = new long[_counters.Count];
			for (var i = 0; i < result.Length; i++) result[i] = Volatile.Read(ref _counters[i][0]);
			return result;
		}
	}
}

public static class ActorUtilizationProbe {
	private const int Messages = 2_000_000;
	private const int Actors = 10_000;

	public static void Run(int[]? workerCounts = null) {
		var spin = 8;
		var perMessageNs = CalibrateSpin(spin);
		Console.WriteLine($"handler cost: SpinWait({spin}) ≈ {perMessageNs:0} ns; message ~1 KB ref, allocated per record; " +
			$"GC {(GCSettings.IsServerGC ? "server" : "workstation")}");
		Console.WriteLine(
			"system     ring workers spread    ns/msg  ideal  imbal  busy  gc0/1M gc1/1M gc2/1M");
		foreach (var workers in workerCounts ?? new[] { 4, 8 })
		foreach (var spread in new[] { Spread.Uniform, Spread.Skewed }) {
			var seq = ActorHostBenchmarks.Generate(spread, Actors, Messages, new Random(42));
			foreach (var ring in new[] { 64, 128, 256, 1024 }) {
				Measure(false, ring, workers, spread, seq, spin, perMessageNs);
				Measure(true, ring, workers, spread, seq, spin, perMessageNs);
			}
		}
	}

	private static void Measure(bool balanced, int ring, int workers, Spread spread, int[] seq,
		int spin, double perMessageNs) {
		var counters = new ProbeCounters();
		var actor = new ProbeActor(counters, spin);
		Func<int, ProbeRecord, bool> tell;
		Action flush;
		Func<bool> idle;
		IDisposable host;
		Action complete;
		if (!balanced) {
			var h = new ActorHost<int, ProbeRecord, AccountState, ProbeActor>(actor, workers, ring);
			h.Start();
			tell = (key, msg) => h.TellDeferred(key, msg);
			flush = h.Flush;
			idle = () => true; // the message count below is the drain check
			host = h;
			complete = () => {
				h.TryComplete();
				h.Completion.Wait();
			};
		} else {
			var h = new BalancedActorHost<int, ProbeRecord, AccountState, ProbeActor>(actor, workers, ring, Actors);
			h.Start();
			tell = (key, msg) => h.TellDeferred(key, msg);
			flush = h.Flush;
			idle = () => h.WaitUntilIdle(TimeSpan.FromMinutes(1));
			host = h;
			complete = () => {
				h.TryComplete();
				h.Completion.Wait();
			};
		}

		// Warm up: touch every actor once, then wait until all of it is handled.
		for (var key = 0; key < Actors; key++) tell(key, new ProbeRecord());
		flush();
		WaitForCount(counters, Actors, flush);
		idle();

		var batch = 32 * workers; // the adapter's poll batch cap
		var idealNs = perMessageNs / workers;
		var before = counters.Snapshot();
		var gc0 = GC.CollectionCount(0);
		var gc1 = GC.CollectionCount(1);
		var gc2 = GC.CollectionCount(2);
		var start = Stopwatch.GetTimestamp();
		for (var i = 0; i < seq.Length; i++) {
			tell(seq[i], new ProbeRecord());
			if (i % batch == batch - 1) flush();
		}

		flush();
		WaitForCount(counters, Actors + (long)seq.Length, flush);
		var wallNs = Stopwatch.GetElapsedTime(start).TotalNanoseconds;
		var per1M = 1_000_000.0 / seq.Length;
		var g0 = (GC.CollectionCount(0) - gc0) * per1M;
		var g1 = (GC.CollectionCount(1) - gc1) * per1M;
		var g2 = (GC.CollectionCount(2) - gc2) * per1M;

		var after = counters.Snapshot();
		long max = 0, total = 0;
		for (var i = 0; i < after.Length; i++) {
			var handled = after[i] - (i < before.Length ? before[i] : 0);
			max = Math.Max(max, handled);
			total += handled;
		}

		var avg = (double)seq.Length / workers;
		var busy = total * perMessageNs / workers / wallNs; // average busy share across workers
		Console.WriteLine(
			$"{(balanced ? "balanced" : "static"),-9} {ring,5} " +
			$"{workers,7} {spread,-8} {wallNs / seq.Length,7:0.0} {idealNs,6:0.0}  {max / avg,5:0.00} {busy,5:P0}  " +
			$"{g0,6:0.0} {g1,6:0.0} {g2,6:0.0}");

		complete();
		host.Dispose();
	}

	private static void WaitForCount(ProbeCounters counters, long target, Action flush) {
		var spin = new SpinWait();
		while (Sum(counters.Snapshot()) < target) {
			flush();
			spin.SpinOnce(sleep1Threshold: -1);
		}
	}

	private static long Sum(long[] values) {
		long sum = 0;
		foreach (var v in values) sum += v;
		return sum;
	}

	// Per-call cost of SpinWait(n) on this machine, single-threaded.
	private static double CalibrateSpin(int n) {
		for (var i = 0; i < 100_000; i++) Thread.SpinWait(n);
		const int calls = 2_000_000;
		var sw = Stopwatch.StartNew();
		for (var i = 0; i < calls; i++) Thread.SpinWait(n);
		return sw.Elapsed.TotalNanoseconds / calls;
	}
}

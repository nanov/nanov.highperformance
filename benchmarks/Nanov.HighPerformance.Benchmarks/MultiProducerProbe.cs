namespace Nanov.HighPerformance.Benchmarks;

using System.Diagnostics;
using Nanov.HighPerformance.Actors;

// ================================================================================================
//  Multi-producer: several producers feed one BalancedActorHost, through a lock or through
//  ActorDispatcher (an MpWorker in front of the host). Each producer builds its poll batch on its own
//  thread (allocates the ~1 KB records; PROBE_PRODUCE adds SpinWait per record as a stand-in for
//  deserialization), then hands it over: lock mode takes the lock once per batch (TellDeferred every
//  record, Flush); dispatcher mode calls TellBatch. Either way placement stays single-threaded.
//  Producers share keys (the sequence is dealt round-robin), so per-key order holds only within a
//  producer. PROBE_SPIN sets the handler's SpinWait (default 8); PROBE_MERGE=1 uses an actor that
//  merges (sums) the messages a worker holds for one actor within a run.
//  Run: dotnet run -c Release --project benchmarks/Nanov.HighPerformance.Benchmarks -- --mp [workers…]
// ================================================================================================

public static class MultiProducerProbe {
	private const int Messages = 2_000_000;
	private const int Actors = 10_000;
	private const int Ring = 128;

	public static void Run(int[]? workerCounts = null) {
		var spin = int.TryParse(Environment.GetEnvironmentVariable("PROBE_SPIN"), out var s) ? s : 8;
		var merge = Environment.GetEnvironmentVariable("PROBE_MERGE") == "1";
		Console.WriteLine($"ring {Ring}; handler SpinWait({spin}); message ~1 KB ref, allocated by the producer" +
			(merge ? "; merging actor (sums)" : ""));
		Console.WriteLine("mode       producers workers spread    ns/msg   Mmsg/s       wait  held-ns/msg");
		foreach (var workers in workerCounts ?? new[] { 4, 8 })
		foreach (var spread in new[] { Spread.Uniform, Spread.Skewed }) {
			var seq = ActorHostBenchmarks.Generate(spread, Actors, Messages, new Random(42));
			foreach (var dispatcher in new[] { false, true })
			foreach (var producers in new[] { 1, 2, 4 })
				if (merge) Measure<MergingProbeActor>(new(new(new(), spin)), dispatcher, producers, workers, spread, seq);
				else Measure<ProbeActor>(new(new(), spin), dispatcher, producers, workers, spread, seq);
		}
	}

	private static void Measure<TActor>(TActor actor, bool dispatcher, int producers, int workers, Spread spread,
		int[] seq) where TActor : struct, IActor<int, ProbeRecord, AccountState>, IProbeActor {
		var counters = actor.Counters;
		using var host = new BalancedActorHost<int, ProbeRecord, AccountState, TActor>(actor, workers, Ring, Actors);
		if (!dispatcher) host.Start();
		var gate = new Lock();
		using var mp = dispatcher
			? new ActorDispatcher<int, ProbeRecord, AccountState, TActor>(host, 1024)
			: null;
		mp?.Start();

		// Warm up: touch every actor once.
		for (var key = 0; key < Actors; key++)
			if (mp is not null) mp.Tell(key, new ProbeRecord());
			else host.TellDeferred(key, new ProbeRecord());
		if (mp is null) host.Flush();
		WaitForCount(counters, Actors);

		var produceSpin = int.TryParse(Environment.GetEnvironmentVariable("PROBE_PRODUCE"), out var ps) ? ps : 0;
		var batch = 32 * workers; // the adapter's poll batch cap
		var lockWaitTicks = new long[producers];
		var holdTicks = new long[producers];
		var threads = new Thread[producers];
		using var go = new ManualResetEventSlim();
		for (var p = 0; p < producers; p++) {
			var id = p;
			threads[p] = new(() => {
				var items = new ActorMessage<int, ProbeRecord>[batch];
				go.Wait();
				var n = 0;
				for (var i = id; i < seq.Length; i += producers) {
					if (produceSpin != 0) Thread.SpinWait(produceSpin); // stand-in for deserialization
					items[n] = new(seq[i], new ProbeRecord());
					if (++n == batch || i + producers >= seq.Length) {
						var t0 = Stopwatch.GetTimestamp();
						if (mp is not null) {
							// The dispatcher holds no lock: time in TellBatch is all wait (claim, full ring), and
							// held stays 0 (hold minus wait below).
							mp.TellBatch(items.AsSpan(0, n));
							var spent = Stopwatch.GetTimestamp() - t0;
							lockWaitTicks[id] += spent;
							holdTicks[id] += spent;
						} else
						lock (gate) {
							lockWaitTicks[id] += Stopwatch.GetTimestamp() - t0;
							for (var j = 0; j < n; j++) host.TellDeferred(items[j].Key, items[j].Msg);
							host.Flush();
							holdTicks[id] += Stopwatch.GetTimestamp() - t0;
						}

						Array.Clear(items, 0, n);
						n = 0;
					}
				}
			}) { IsBackground = true, Name = $"producer-{p}" };
			threads[p].Start();
		}

		var gc0 = GC.CollectionCount(0);
		var start = Stopwatch.GetTimestamp();
		go.Set();
		foreach (var t in threads) t.Join();
		WaitForCount(counters, Actors + (long)seq.Length);
		var wall = Stopwatch.GetElapsedTime(start);

		long waited = 0, held = 0;
		foreach (var w in lockWaitTicks) waited += w;
		foreach (var h in holdTicks) held += h;
		held -= waited;
		var waitShare = waited / (double)Stopwatch.Frequency / producers / wall.TotalSeconds;
		Console.WriteLine(
			$"{(dispatcher ? "dispatcher" : "lock"),-10} {producers,9} {workers,7} {spread,-8} {wall.TotalNanoseconds / seq.Length,7:0.0} " +
			$"{seq.Length / wall.TotalSeconds / 1e6,8:0.00}  {waitShare,8:P0}  {held * 1e9 / Stopwatch.Frequency / seq.Length,8:0.0}  gc0 {GC.CollectionCount(0) - gc0}");

		if (mp is not null) mp.TryComplete(); // drains, then completes the host
		else host.TryComplete();
		host.Completion.Wait();
	}

	private static void WaitForCount(ProbeCounters counters, long target) {
		var spin = new SpinWait();
		while (true) {
			long sum = 0;
			foreach (var c in counters.Snapshot()) sum += c;
			if (sum >= target) return;
			spin.SpinOnce(sleep1Threshold: -1);
		}
	}
}

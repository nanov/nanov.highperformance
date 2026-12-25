namespace Nanov.HighPerformance.Benchmarks;

using System.Runtime.InteropServices;
using BenchmarkDotNet.Attributes;
using Nanov.HighPerformance.Actors;
using Nanov.HighPerformance.Threading.Workers;

// ================================================================================================
//  ActorHost steady-state throughput across three dimensions:
//    • Workers — threads the actors are spread over.
//    • Actors  — distinct keys.
//    • Spread  — how the messages fall on those actors:
//        Uniform — every message picks a random actor.
//        Skewed  — Zipf(s = 1): a few hot actors get most of the traffic.
//        Bursty  — runs of 16 consecutive messages to the same (random) actor.
//
//  One producer thread tells Messages deposits following a pre-generated key sequence (fixed seed, no
//  arithmetic in the loop), then one end marker per worker, and waits for all markers. Reported per
//  message. Every system does the same work per message: add to the key's total, check the marker flag.
//
//  Systems, same key → worker routing (ActorHost.WorkerOf):
//    • RawSpWorkers   — floor: SpWorkers set up, staged and flushed exactly like the host's, state in a
//                      per-worker long[] indexed by key (no map).
//    • ActorHostBatched — TellDeferred per message + Flush every PollBatch messages: a bounded source poll.
//                      Workers get runs instead of single messages. (Tell per message lost to it; see memory.md.)
//  (An earlier run also had SpWorkers + Dictionary: within noise of the others, so the map isn't the cost.)
//
//  Built once per case; every actor touched once before measuring, so thread start-up and first-touch
//  activation are outside the measured region.
// ================================================================================================

public enum Spread {
	Uniform,
	Skewed,
	Bursty
}

public struct Account {
	public long Total;
}

public readonly record struct Deposit(long Amount, bool End = false);

public readonly record struct KeyedDeposit(int Key, long Amount, bool End = false);

/// <summary>Counts end markers seen by the workers; the producer waits for one per active worker.</summary>
public sealed class EndSignal {
	private long _seen;

	public void Signal() => Interlocked.Increment(ref _seen);

	public void WaitFor(long target) {
		var spin = new SpinWait();
		while (Volatile.Read(ref _seen) < target)
			spin.SpinOnce(sleep1Threshold: -1);
	}

	public long Seen => Volatile.Read(ref _seen);
}

public readonly struct AccountActor : IActor<int, Deposit, Account> {
	private readonly EndSignal _end;

	public AccountActor(EndSignal end) => _end = end;

	// No persistence in the benchmark: new actors start empty, nothing is saved. Empty hooks compile away.
	public void Load(int key, out Account state) => state = default;
	public void Save(int key, in Account state) { }
	public void Unload(int key, ref Account state) { }

	public void Receive(int key, ref Account state, in Deposit msg) {
		state.Total += msg.Amount;
		if (msg.End) _end.Signal();
	}

	public void OnError(int key, Exception error) { }
}

public readonly struct RawHandler : IWorkerHandler<KeyedDeposit> {
	private readonly long[] _totals;
	private readonly EndSignal _end;

	public RawHandler(long[] totals, EndSignal end) {
		_totals = totals;
		_end = end;
	}

	public void Handle(KeyedDeposit item) {
		_totals[item.Key] += item.Amount;
		if (item.End) _end.Signal();
	}

	public void OnBatchEnd() { }
	public void OnError(Exception error) { }
	public void OnCompleted(Exception? error) { }
}

[MemoryDiagnoser]
[SimpleJob(warmupCount: 3, iterationCount: 10)]
public class ActorHostBenchmarks {
	private const int Messages = 1_000_000;
	private const int Capacity = 1024;
	private const int BurstLength = 16;
	private const int PollBatch = 256;

	[Params(4, 8)]
	public int Workers;

	[Params(16, 10_000, 1_000_000)]
	public int Actors;

	[Params(Spread.Uniform, Spread.Skewed, Spread.Bursty)]
	public Spread Spread;

	private int[] _sequence = null!; // the key of each measured message
	private int[] _workerOfKey = null!;
	private int[] _endKeys = null!; // one key per worker that hosts at least one actor
	private EndSignal _end = null!;
	private ActorHost<int, Deposit, Account, AccountActor>? _host;
	private SpWorker<KeyedDeposit, RawHandler>[]? _raw;

	private void Prepare() {
		_end = new();
		using (var probe = new ActorHost<int, Deposit, Account, AccountActor>(default, Workers, 1)) {
			_workerOfKey = new int[Actors];
			for (var key = 0; key < Actors; key++)
				_workerOfKey[key] = probe.WorkerOf(key);
		}

		var endKeys = new int[Workers];
		Array.Fill(endKeys, -1);
		for (var key = 0; key < Actors; key++)
			if (endKeys[_workerOfKey[key]] < 0) endKeys[_workerOfKey[key]] = key;
		_endKeys = Array.FindAll(endKeys, k => k >= 0);
		_sequence = Generate(Spread, Actors, Messages, new Random(42));
	}

	internal static int[] Generate(Spread spread, int actors, int count, Random rng) {
		var seq = new int[count];
		switch (spread) {
			case Spread.Uniform:
				for (var i = 0; i < count; i++) seq[i] = rng.Next(actors);
				break;
			case Spread.Bursty:
				for (var i = 0; i < count; i++)
					seq[i] = i % BurstLength == 0 ? rng.Next(actors) : seq[i - 1];
				break;
			case Spread.Skewed: {
				// Zipf(s = 1) over ranks, ranks mapped to a random permutation of actors so the hot ones aren't
				// the low key ids.
				var cdf = new double[actors];
				var sum = 0.0;
				for (var r = 0; r < actors; r++) cdf[r] = sum += 1.0 / (r + 1);
				var perm = new int[actors];
				for (var i = 0; i < actors; i++) perm[i] = i;
				rng.Shuffle(perm);
				for (var i = 0; i < count; i++) {
					var u = rng.NextDouble() * sum;
					var rank = Array.BinarySearch(cdf, u);
					if (rank < 0) rank = ~rank;
					seq[i] = perm[Math.Min(rank, actors - 1)];
				}

				break;
			}
		}

		return seq;
	}

	// --- ActorHost ---------------------------------------------------------------------------------

	[GlobalSetup(Target = nameof(ActorHostBatched))]
	public void SetupHost() {
		Prepare();
		_host = new(new AccountActor(_end), Workers, Capacity);
		_host.Start();
		for (var key = 0; key < Actors; key++)
			_host.Tell(key, new Deposit(1));
		foreach (var key in _endKeys)
			_host.Tell(key, new Deposit(0, End: true));
		_end.WaitFor(_endKeys.Length);
	}

	[GlobalCleanup(Target = nameof(ActorHostBatched))]
	public void CleanupHost() {
		_host!.TryComplete();
		_host.Completion.Wait();
		_host.Dispose();
	}

	[Benchmark(OperationsPerInvoke = Messages)]
	public long ActorHostBatched() {
		var host = _host!;
		var seq = _sequence;
		var target = _end.Seen + _endKeys.Length;
		for (var i = 0; i < seq.Length; i++) {
			host.TellDeferred(seq[i], new Deposit(1));
			if ((i & (PollBatch - 1)) == PollBatch - 1) host.Flush();
		}

		host.Flush();
		foreach (var key in _endKeys)
			host.Tell(key, new Deposit(0, End: true));
		_end.WaitFor(target);
		return target;
	}

	// --- raw SpWorkers (floor) ---------------------------------------------------------------------

	[GlobalSetup(Target = nameof(RawSpWorkers))]
	public void SetupRaw() {
		Prepare();
		_raw = new SpWorker<KeyedDeposit, RawHandler>[Workers];
		for (var w = 0; w < Workers; w++) {
			// Same release policy as ActorHost's workers.
			_raw[w] = new(new RawHandler(new long[Actors], _end), Capacity, release: ProducerRelease.Batched,
				releaseEvery: Capacity / 2);
			_raw[w].Start();
		}

		for (var key = 0; key < Actors; key++)
			_raw[_workerOfKey[key]].Dispatch(new(key, 1));
		foreach (var key in _endKeys)
			_raw[_workerOfKey[key]].Dispatch(new(key, 0, End: true));
		_end.WaitFor(_endKeys.Length);
	}

	[GlobalCleanup(Target = nameof(RawSpWorkers))]
	public void CleanupRaw() => StopAll(_raw!);

	[Benchmark(Baseline = true, OperationsPerInvoke = Messages)]
	public long RawSpWorkers() {
		var raw = _raw!;
		var route = _workerOfKey;
		var seq = _sequence;
		var target = _end.Seen + _endKeys.Length;
		for (var i = 0; i < seq.Length; i++) {
			var key = seq[i];
			var worker = raw[route[key]];
			if (!worker.HasRoom()) FlushAll(raw); // as ActorHost does before it waits on a full worker
			worker.DispatchDeferred(new(key, 1));
			if ((i & (PollBatch - 1)) == PollBatch - 1) FlushAll(raw);
		}

		FlushAll(raw);
		foreach (var key in _endKeys)
			raw[route[key]].Dispatch(new(key, 0, End: true));
		_end.WaitFor(target);
		return target;
	}

	private static void FlushAll(SpWorker<KeyedDeposit, RawHandler>[] workers) {
		foreach (var w in workers) w.Flush();
	}

	private static void StopAll<THandler>(SpWorker<KeyedDeposit, THandler>[] workers)
		where THandler : struct, IWorkerHandler<KeyedDeposit> {
		foreach (var w in workers) w.TryComplete();
		foreach (var w in workers) {
			w.Completion.Wait();
			w.Dispose();
		}
	}
}

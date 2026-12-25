namespace Nanov.HighPerformance.Benchmarks;

using BenchmarkDotNet.Attributes;
using Nanov.HighPerformance.Actors;

// ================================================================================================
//  Static key → worker hashing (ActorHost) vs load-balanced placement (BalancedActorHost): a key with
//  messages in flight always stays with them; an idle key goes to the next worker in turn at or below the
//  average queue. (Sticky, two-choices and round-robin variants were measured and removed — memory.md.)
//
//  State is a 128 B reference type, as production will have it.
//
//  HandlerCost is the actor's per-message work (busy spin iterations; ~36 ns each on an M4). At 0 the
//  sender is the bottleneck and placement can't matter; with real work the workers are, and how evenly
//  they're loaded decides throughput. Skewed = Zipf(s=1): hot keys, which static hashing can pile onto
//  one worker. Every case sends through TellDeferred + Flush every PollBatch (the Kafka adapter's path).
// ================================================================================================

/// <summary>
///   Actor state as production will have it: a reference type with a realistic payload (128 B of fields).
///   Allocated once per actor, in Load; never per message.
/// </summary>
public sealed class AccountState {
	public long Total;
#pragma warning disable CS0169, IDE0051 // padding to a realistic state size
	private long _p1, _p2, _p3, _p4, _p5, _p6, _p7, _p8, _p9, _p10, _p11, _p12, _p13, _p14, _p15;
#pragma warning restore CS0169, IDE0051
}

public readonly struct WorkActor : IActor<int, Deposit, AccountState> {
	private readonly EndSignal _end;
	private readonly int _spin;

	public WorkActor(EndSignal end, int spin) {
		_end = end;
		_spin = spin;
	}

	public void Load(int key, out AccountState state) => state = new();
	public void Save(int key, in AccountState state) { }
	public void Unload(int key, ref AccountState state) { }

	public void Receive(int key, ref AccountState state, in Deposit msg) {
		if (_spin != 0) Thread.SpinWait(_spin);
		state.Total += msg.Amount;
		if (msg.End) _end.Signal();
	}

	public void OnError(int key, Exception error) { }
}

[MemoryDiagnoser]
[SimpleJob(warmupCount: 3, iterationCount: 10)]
public class ActorPlacementBenchmarks {
	private const int Messages = 1_000_000;
	private const int Capacity = 128; // the measured sweet spot for large reference messages (memory.md)
	private const int PollBatch = 256;

	[Params(4, 8)]
	public int Workers;

	[Params(10_000, 1_000_000)]
	public int Actors;

	[Params(Spread.Uniform, Spread.Skewed)]
	public Spread Spread;

	[Params(0, 8)]
	public int HandlerCost;

	private int[] _sequence = null!;
	private EndSignal _end = null!;
	private ActorHost<int, Deposit, AccountState, WorkActor>? _static;
	private BalancedActorHost<int, Deposit, AccountState, WorkActor>? _balanced;
	private int[] _endKeys = null!;

	private void Prepare() {
		_end = new();
		_sequence = ActorHostBenchmarks.Generate(Spread, Actors, Messages, new Random(42));
	}

	// --- static hashing ----------------------------------------------------------------------------

	[GlobalSetup(Target = nameof(Static))]
	public void SetupStatic() {
		Prepare();
		_static = new(new WorkActor(_end, HandlerCost), Workers, Capacity);
		var endKeys = new int[Workers];
		Array.Fill(endKeys, -1);
		for (var key = 0; key < Actors; key++) {
			var w = _static.WorkerOf(key);
			if (endKeys[w] < 0) endKeys[w] = key;
		}

		_endKeys = Array.FindAll(endKeys, k => k >= 0);
		_static.Start();
		for (var key = 0; key < Actors; key++) _static.TellDeferred(key, new Deposit(1));
		_static.Flush();
		foreach (var key in _endKeys) _static.Tell(key, new Deposit(0, End: true));
		_end.WaitFor(_endKeys.Length);
	}

	[GlobalCleanup(Target = nameof(Static))]
	public void CleanupStatic() {
		_static!.TryComplete();
		_static.Completion.Wait();
		_static.Dispose();
	}

	[Benchmark(Baseline = true, OperationsPerInvoke = Messages)]
	public long Static() {
		var host = _static!;
		var seq = _sequence;
		var target = _end.Seen + _endKeys.Length;
		for (var i = 0; i < seq.Length; i++) {
			host.TellDeferred(seq[i], new Deposit(1));
			if ((i & (PollBatch - 1)) == PollBatch - 1) host.Flush();
		}

		host.Flush();
		foreach (var key in _endKeys) host.Tell(key, new Deposit(0, End: true));
		_end.WaitFor(target);
		return target;
	}

	// --- balanced placement -------------------------------------------------------------------------
	// Placement decides where a key lands, so there's no per-worker end marker; the run ends when every
	// message sent has been handled (WaitUntilIdle reads each worker's done counter).

	[GlobalSetup(Target = nameof(Balanced))]
	public void SetupBalanced() {
		Prepare();
		_balanced = new(new WorkActor(_end, HandlerCost), Workers, Capacity, Actors);
		_balanced.Start();
		for (var key = 0; key < Actors; key++) _balanced.TellDeferred(key, new Deposit(1));
		if (!_balanced.WaitUntilIdle(TimeSpan.FromMinutes(1))) throw new TimeoutException("setup");
	}

	[GlobalCleanup(Target = nameof(Balanced))]
	public void CleanupBalanced() {
		_balanced!.TryComplete();
		_balanced.Completion.Wait();
		_balanced.Dispose();
	}

	[Benchmark(OperationsPerInvoke = Messages)]
	public bool Balanced() {
		var host = _balanced!;
		var seq = _sequence;
		for (var i = 0; i < seq.Length; i++) {
			host.TellDeferred(seq[i], new Deposit(1));
			if ((i & (PollBatch - 1)) == PollBatch - 1) host.Flush();
		}

		// A stall must fail the run, not show up as a one-minute timing.
		return host.WaitUntilIdle(TimeSpan.FromMinutes(1)) ? true : throw new TimeoutException("The balanced host did not go idle.");
	}
}

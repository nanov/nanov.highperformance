namespace Nanov.HighPerformance.Benchmarks;

using System;
using System.Threading;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Engines;
using Nanov.HighPerformance.Threading.Workers;

// ================================================================================================
//  MpWorker throughput: 1, 2 or 4 producer threads push Total reference messages (preallocated, so the
//  queue is measured, not allocation) into one worker with a trivial handler, as single Dispatch calls
//  or as DispatchBatch runs of 128. Ring capacity 1024. One op = Total messages end to end (the op ends
//  when the consumer has handled the last one), so msg/s = Total / Mean and rows are comparable across
//  producer counts. MpWorkerBaselineBenchmarks is the single-producer SpWorker over the same harness.
//  Producer threads are long-lived and parked between ops: an op allocates nothing.
//  Run: dotnet run -c Release --project benchmarks/Nanov.HighPerformance.Benchmarks -- --filter '*MpWorker*'
// ================================================================================================

/// <summary>Consumer-side tally: only the worker thread touches it during an op.</summary>
public sealed class MpTally {
	public readonly ManualResetEventSlim Done = new(false);
	public long Count;
	public long Sum;
	public long Target;

	public void Arm(long target) {
		Count = 0;
		Target = target;
		Done.Reset();
	}
}

public readonly struct MpTallyHandler : IWorkerHandler<RefMsg> {
	private readonly MpTally _tally;
	public MpTallyHandler(MpTally tally) => _tally = tally;

	public void Handle(RefMsg item) {
		var tally = _tally;
		tally.Sum += item.Key;
		if (++tally.Count == tally.Target) tally.Done.Set();
	}

	public void OnBatchEnd() { }
	public void OnError(Exception error) { }
	public void OnCompleted(Exception? error) { }
}

/// <summary>Long-lived producer threads; <see cref="Run" /> runs one body on each and waits for all.</summary>
public sealed class MpProducerPool : IDisposable {
	private readonly SemaphoreSlim[] _go;
	private readonly CountdownEvent _done;
	private readonly Thread[] _threads;
	private Action<int>? _body;
	private volatile bool _exit;

	public MpProducerPool(int producers) {
		_go = new SemaphoreSlim[producers];
		_done = new CountdownEvent(producers);
		_threads = new Thread[producers];
		for (var p = 0; p < producers; p++) {
			var id = p;
			_go[p] = new SemaphoreSlim(0);
			_threads[p] = new Thread(() => Loop(id)) { IsBackground = true, Name = $"mp-producer-{p}" };
			_threads[p].Start();
		}
	}

	public void Run(Action<int> body) {
		_body = body;
		_done.Reset();
		foreach (var go in _go) go.Release();
		_done.Wait();
	}

	public void Dispose() {
		_exit = true;
		foreach (var go in _go) go.Release();
		foreach (var t in _threads) t.Join();
		foreach (var go in _go) go.Dispose();
		_done.Dispose();
	}

	private void Loop(int id) {
		while (true) {
			_go[id].Wait();
			if (_exit) return;
			_body!(id);
			_done.Signal();
		}
	}
}

public abstract class MpWorkerBenchmarkBase {
	public const int Total = 1 << 22;
	public const int Capacity = 1024;
	public const int Batch = 128;

	protected readonly MpTally Tally = new();
	protected MpProducerPool Pool = null!;
	protected RefMsg[][] Messages = null!;

	protected void SetupProducers(int producers) {
		Pool = new MpProducerPool(producers);
		Messages = new RefMsg[producers][];
		for (var p = 0; p < producers; p++) {
			Messages[p] = new RefMsg[Batch];
			for (var i = 0; i < Batch; i++) Messages[p][i] = new RefMsg { Key = i };
		}
	}

	protected void CleanupProducers() {
		Pool.Dispose();
		Tally.Done.Dispose();
	}

	protected long RunOp(Action<int> body) {
		Tally.Arm(Total);
		Pool.Run(body);
		Tally.Done.Wait();
		return Tally.Sum;
	}
}

[MemoryDiagnoser]
[MinColumn, MaxColumn, MedianColumn]
[SimpleJob(RunStrategy.Monitoring, launchCount: 1, warmupCount: 3, iterationCount: 15)]
public class MpWorkerBenchmarks : MpWorkerBenchmarkBase {
	private MpWorker<RefMsg, MpTallyHandler> _worker = null!;
	private Action<int> _dispatch = null!;
	private Action<int> _dispatchBatch = null!;

	[Params(1, 2, 4)]
	public int Producers;

	[GlobalSetup]
	public void Setup() {
		SetupProducers(Producers);
		_worker = new MpWorker<RefMsg, MpTallyHandler>(new MpTallyHandler(Tally), Capacity);
		_worker.Start();
		var perProducer = Total / Producers;
		_dispatch = p => {
			var worker = _worker;
			var messages = Messages[p];
			for (var i = 0; i < perProducer; i++) worker.Dispatch(messages[i & (Batch - 1)]);
		};
		_dispatchBatch = p => {
			var worker = _worker;
			var messages = Messages[p];
			for (var i = 0; i < perProducer; i += Batch) worker.DispatchBatch(messages);
		};
	}

	[GlobalCleanup]
	public void Cleanup() {
		_worker.Dispose();
		CleanupProducers();
	}

	[Benchmark(Baseline = true)]
	public long Dispatch() => RunOp(_dispatch);

	[Benchmark]
	public long DispatchBatch128() => RunOp(_dispatchBatch);
}

/// <summary>The tuned single-producer sibling over the same harness: the floor an MP ring can approach.</summary>
[MemoryDiagnoser]
[MinColumn, MaxColumn, MedianColumn]
[SimpleJob(RunStrategy.Monitoring, launchCount: 1, warmupCount: 3, iterationCount: 15)]
public class MpWorkerBaselineBenchmarks : MpWorkerBenchmarkBase {
	private SpWorker<RefMsg, MpTallyHandler> _worker = null!;
	private Action<int> _dispatch = null!;
	private Action<int> _dispatchDeferred = null!;

	[GlobalSetup]
	public void Setup() {
		SetupProducers(1);
		_worker = new SpWorker<RefMsg, MpTallyHandler>(new MpTallyHandler(Tally), Capacity);
		_worker.Start();
		_dispatch = p => {
			var worker = _worker;
			var messages = Messages[p];
			for (var i = 0; i < Total; i++) worker.Dispatch(messages[i & (Batch - 1)]);
		};
		_dispatchDeferred = p => {
			var worker = _worker;
			var messages = Messages[p];
			for (var i = 0; i < Total; i += Batch) {
				for (var j = 0; j < Batch; j++) worker.DispatchDeferred(messages[j]);
				worker.Flush();
			}
		};
	}

	[GlobalCleanup]
	public void Cleanup() {
		_worker.Dispose();
		CleanupProducers();
	}

	[Benchmark(Baseline = true)]
	public long SpWorker_Dispatch() => RunOp(_dispatch);

	[Benchmark]
	public long SpWorker_DeferredFlush128() => RunOp(_dispatchDeferred);
}

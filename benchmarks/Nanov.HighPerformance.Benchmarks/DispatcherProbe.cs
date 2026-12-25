namespace Nanov.HighPerformance.Benchmarks;

using System.Diagnostics;
using Nanov.HighPerformance.Actors;

// ================================================================================================
//  ActorDispatcher with FIFO actors, in the two cases it must be good at (public API only, so the same
//  file runs against any build of the dispatcher):
//    keep   workers keep up: ns per message, per-message Tell, 1 source and 4 sources on shared keys.
//    paced  one source at a fixed rate: latency from Tell to Receive.
//    stuck  one worker is held inside one actor's Receive for GateMs. A main source sends to every key at
//           MainRate, a second one sends 1 message per 100 of it over the SAME keys. Reported for the time
//           the gate is closed: how long each source waited in Tell, how many of the second source's
//           messages arrived before the gate opened, and the latency of those that did.
//  Run: … -- --dispatcher keep|paced|stuck [rounds]
// ================================================================================================

public readonly record struct Timed(long SentAt, int Source, int Seq);

public sealed class DispatcherProbeState {
	public const int Sources = 4;
	public readonly PaddedCount[] Received = new PaddedCount[64]; // per worker thread
	public readonly ManualResetEventSlim Gate = new(true);
	public int GateKey = -1;
	public volatile bool Gated;
	public long[]? ReceivedAt; // second source's receive times, by Seq
	public long[]? Latency; // by Seq, ticks
	private int _threads;
	[ThreadStatic] private static int t_index;
	[ThreadStatic] private static DispatcherProbeState? t_owner;

	[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Explicit, Size = 128)]
	public struct PaddedCount {
		[System.Runtime.InteropServices.FieldOffset(0)] public long Value;
	}

	public void Count() {
		if (t_owner != this) {
			t_owner = this;
			t_index = Interlocked.Increment(ref _threads) - 1;
		}

		ref var slot = ref Received[t_index].Value;
		Volatile.Write(ref slot, slot + 1);
	}

	public long Total {
		get {
			long sum = 0;
			for (var i = 0; i < Received.Length; i++) sum += Volatile.Read(ref Received[i].Value);
			return sum;
		}
	}

	public void WaitFor(long target) {
		var spin = new SpinWait();
		while (Total < target) spin.SpinOnce(sleep1Threshold: -1);
	}
}

public readonly struct TimedActor : IActor<int, Timed, long> {
	private readonly DispatcherProbeState _s;

	public TimedActor(DispatcherProbeState s) => _s = s;

	public void Load(int key, out long state) => state = 0;
	public void Save(int key, in long state) { }
	public void Unload(int key, ref long state) { }
	public void OnError(int key, Exception error) { }

	public void Receive(int key, ref long state, in Timed msg) {
		state++;
		if (msg.SentAt != 0) {
			var now = Stopwatch.GetTimestamp();
			if (_s.Latency is { } latency && (uint)msg.Seq < (uint)latency.Length) latency[msg.Seq] = now - msg.SentAt;
			if (msg.Source == 1 && _s.ReceivedAt is { } at) at[msg.Seq] = now;
		}

		if (key == _s.GateKey && !_s.Gate.IsSet) {
			_s.Gated = true;
			_s.Gate.Wait();
		}

		_s.Count();
	}
}

public static class DispatcherProbe {
	private const int Workers = 4;
	private const int Keys = 10_000;
	private const int GateMs = 2_000;
	private const int MainRate = 500_000;

	public static void Run(string[] args) {
		var mode = args.Length > 0 ? args[0] : "keep";
		var rounds = args.Length > 1 ? int.Parse(args[1]) : 5;
		switch (mode) {
			case "keep":
				foreach (var ring in new[] { 128, 1024 })
				foreach (var sources in new[] { 1, 4 })
					Report($"keep sources={sources} ring={ring}", "ns/msg", rounds, () => Keep(sources, ring));
				break;
			case "paced":
				foreach (var rate in new[] { 100_000, 1_000_000, 4_000_000 }) Paced(rate, rounds);
				break;
			case "stuck":
				foreach (var ring in new[] { 128, 1024 })
					for (var r = 0; r < rounds; r++) Stuck(ring, r);
				break;
		}
	}

	private static void Report(string name, string unit, int rounds, Func<double> measure) {
		measure(); // warm-up
		var v = new double[rounds];
		for (var r = 0; r < rounds; r++) v[r] = measure();
		Array.Sort(v);
		Console.WriteLine($"{name,-28} median {v[rounds / 2],7:0.0}  min {v[0],7:0.0}  max {v[^1],7:0.0} {unit}");
	}

	private static ActorDispatcher<int, Timed, long, TimedActor> New(DispatcherProbeState s, int ring) {
		var d = new ActorDispatcher<int, Timed, long, TimedActor>(new(new(s), Workers, ring, Keys), 1024);
		d.Start();
		for (var k = 0; k < Keys; k++) d.Tell(k, default);
		s.WaitFor(Keys);
		return d;
	}

	private static double Keep(int sources, int ring) {
		const int n = 2_000_000;
		var s = new DispatcherProbeState();
		using var d = New(s, ring);
		var keys = ActorHostBenchmarks.Generate(Spread.Uniform, Keys, n, new Random(42));
		using var go = new ManualResetEventSlim();
		var threads = new Thread[sources];
		for (var p = 0; p < sources; p++) {
			var id = p;
			threads[p] = new(() => {
				go.Wait();
				for (var i = id; i < n; i += sources) d.Tell(keys[i], default);
			}) { IsBackground = true };
			threads[p].Start();
		}

		var allocated = GC.GetTotalAllocatedBytes(precise: true);
		var start = Stopwatch.GetTimestamp();
		go.Set();
		s.WaitFor(Keys + n);
		var ns = Stopwatch.GetElapsedTime(start).TotalNanoseconds / n;
		allocated = GC.GetTotalAllocatedBytes(precise: true) - allocated;
		if (allocated > n / 10) Console.WriteLine($"  allocated {(double)allocated / n:0.00} B/msg");
		foreach (var t in threads) t.Join();
		return ns;
	}

	private static void Paced(int rate, int rounds) {
		var p50 = new double[rounds];
		var p99 = new double[rounds];
		var s = new DispatcherProbeState();
		using var d = New(s, 1024);
		var keys = ActorHostBenchmarks.Generate(Spread.Uniform, Keys, 1 << 20, new Random(42));
		for (var r = -1; r < rounds; r++) {
			var n = Math.Min(rate, 2_000_000);
			s.Latency = new long[n];
			var before = s.Total;
			Send(rate, n, i => d.Tell(keys[i & (keys.Length - 1)], new(Stopwatch.GetTimestamp(), 0, i)));
			s.WaitFor(before + n);
			if (r < 0) continue;
			Array.Sort(s.Latency);
			p50[r] = Us(s.Latency[n / 2]);
			p99[r] = Us(s.Latency[(int)(n * 0.99)]);
		}

		Array.Sort(p50);
		Array.Sort(p99);
		Console.WriteLine($"paced {rate,9:N0}/s   p50 {p50[rounds / 2],7:0.00} ({p50[0]:0.00})   p99 {p99[rounds / 2],8:0.00} ({p99[0]:0.00}) us, median (best)");
	}

	private static void Send(int rate, int n, Action<int> tell) {
		var step = (double)Stopwatch.Frequency / rate;
		var start = Stopwatch.GetTimestamp();
		for (var i = 0; i < n; i++) {
			var due = start + (long)(i * step);
			while (Stopwatch.GetTimestamp() < due) Thread.SpinWait(1);
			tell(i);
		}
	}

	private static void Stuck(int ring, int round) {
		var s = new DispatcherProbeState();
		using var d = New(s, ring);
		var keys = ActorHostBenchmarks.Generate(Spread.Uniform, Keys, 1 << 20, new Random(round));
		s.ReceivedAt = new long[MainRate];
		var second = new long[MainRate]; // second source: sent at, by Seq
		var stop = false;
		long mainSent = 0, mainWait = 0, secondWait = 0, secondCount = 0, longestMain = 0, mainInTell = 0, secondInTell = 0;
		s.GateKey = 0;
		s.Gate.Reset();
		d.Tell(0, default);
		SpinWait.SpinUntil(() => s.Gated);
		var begin = Stopwatch.GetTimestamp();
		var until = begin + (long)(GateMs / 1e3 * Stopwatch.Frequency);
		Thread Source(int rate, int source, Action<long, int> after) {
			var t = new Thread(() => {
				var step = (double)Stopwatch.Frequency / rate;
				var due = (double)Stopwatch.GetTimestamp();
				for (var i = 0; !Volatile.Read(ref stop); i++) {
					while (Stopwatch.GetTimestamp() < due) Thread.SpinWait(1);
					due += step;
					var t0 = Stopwatch.GetTimestamp();
					if (source == 1) second[i] = t0;
					Volatile.Write(ref source == 1 ? ref secondInTell : ref mainInTell, t0);
					d.Tell(keys[(i * 7 + source) & (keys.Length - 1)], new(t0, source, i));
					Volatile.Write(ref source == 1 ? ref secondInTell : ref mainInTell, 0);
					var spent = Stopwatch.GetTimestamp() - t0;
					after(spent, i);
				}
			}) { IsBackground = true };
			t.Start();
			return t;
		}

		var a = Source(MainRate, 0, (spent, _) => {
			mainSent++;
			mainWait += spent;
			longestMain = Math.Max(longestMain, spent);
		});
		var b = Source(MainRate / 100, 1, (spent, _) => {
			secondWait += spent;
			secondCount++;
		});
		Thread.Sleep(GateMs);
		// Time both sources have been inside a Tell that has not returned yet.
		var now = Stopwatch.GetTimestamp();
		var mainStuck = Volatile.Read(ref mainInTell) is var m and not 0 ? now - m : 0;
		var secondStuck = Volatile.Read(ref secondInTell) is var q and not 0 ? now - q : 0;
		var sentMain = Volatile.Read(ref mainSent);
		var opened = Stopwatch.GetTimestamp();
		Volatile.Write(ref stop, true);
		s.Gate.Set();
		a.Join();
		b.Join();
		s.WaitFor(Keys + 1 + mainSent + secondCount);
		var early = new List<long>();
		for (var i = 0; i < secondCount; i++)
			if (s.ReceivedAt[i] < opened) early.Add(s.ReceivedAt[i] - second[i]);
		early.Sort();
		Console.WriteLine(
			$"stuck ring={ring,4} main sent {sentMain,9:N0} of {MainRate * (GateMs / 1000.0):N0} (blocked at the end for {mainStuck * 1e3 / Stopwatch.Frequency,6:0} ms)" +
			$" | second: sent {secondCount,6:N0} of {MainRate / 100 * (GateMs / 1000.0):N0} (blocked {secondStuck * 1e3 / Stopwatch.Frequency,5:0} ms), arrived before the gate opened {early.Count / (double)secondCount,6:P1}," +
			(early.Count == 0 ? " none" : $" p50 {Us(early[early.Count / 2]),6:0.0} p99 {Us(early[(int)(early.Count * 0.99)]),8:0.0} us"));
	}

	private static double Us(long ticks) => ticks * 1e6 / Stopwatch.Frequency;
}

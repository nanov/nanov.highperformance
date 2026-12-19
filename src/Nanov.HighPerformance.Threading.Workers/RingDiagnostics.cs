#if WORKER_DIAGNOSTICS
namespace Nanov.HighPerformance.Threading.Workers;

using System.Runtime.InteropServices;

/// <summary>
///   Diagnostic builds only (<c>-p:WorkerDiagnostics=true</c>): how often each side of a ring waited and
///   woke the other. Every counter is written by one side only (no atomics; read them after the run).
/// </summary>
[StructLayout(LayoutKind.Sequential)]
public sealed class RingDiagnostics {
	// Producer side (the dispatching thread).
	public long ProducerWaits; // entered the full-ring slow path
	public long ProducerParks; // actually parked on the event (after the spin phase)
	public long ItemSignals; // Set() on the consumer's event (consumer's parked flag was up)
	public long Backlogged; // items that went to the producer backlog (ring full)

#pragma warning disable CS0169, IDE0051 // padding
	private readonly long _p1, _p2, _p3, _p4, _p5, _p6, _p7, _p8, _p9, _p10, _p11, _p12; // keep sides apart
#pragma warning restore CS0169, IDE0051

	// Consumer side (the worker thread).
	public long ConsumerWaits; // entered the empty-ring slow path
	public long ConsumerParks; // actually parked on the event (after the spin phase)
	public long SpaceSignals; // Set() on the producer's event (producer's parked flag was up)

	public override string ToString() =>
		$"producer waits {ProducerWaits} parks {ProducerParks} item-signals {ItemSignals} backlogged {Backlogged} | " +
		$"consumer waits {ConsumerWaits} parks {ConsumerParks} space-signals {SpaceSignals}";
}
#endif

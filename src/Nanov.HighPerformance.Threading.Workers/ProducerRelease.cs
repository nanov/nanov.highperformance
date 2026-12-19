namespace Nanov.HighPerformance.Threading.Workers;

/// <summary>How a worker frees ring slots for a producer that is waiting on a full ring.</summary>
public enum ProducerRelease {
	/// <summary>
	///   Publish freed slots after every item once the producer has waited through its first spin phase
	///   (about 40 microseconds): its wait is bounded by that plus one handler. A producer that has
	///   waited less is released at the worker's normal pace, so handlers faster than that do not run
	///   in lock-step with it; slower ones do, one slot at a time, with a cross-core handshake per item
	///   paid on the worker.
	/// </summary>
	Eager,

	/// <summary>
	///   Publish freed slots only at the worker's normal pace (every few items and at every run end), as
	///   the Disruptor's consumers do: a waiting producer refills a batch at a time and the worker does no
	///   extra work for it. Its wait is bounded by one batch of handlers instead of one.
	/// </summary>
	Batched
}

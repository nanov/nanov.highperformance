namespace Nanov.HighPerformance.Threading.Workers;

/// <summary>How a worker frees ring slots for a producer that is waiting on a full ring.</summary>
public enum ProducerRelease {
	/// <summary>
	///   Publish freed slots after every item while the producer waits: its wait is bounded by one
	///   handler. Under sustained full load this runs producer and worker in lock-step, one slot at a
	///   time, with a cross-core handshake per item paid on the worker.
	/// </summary>
	Eager,

	/// <summary>
	///   Publish freed slots only at the worker's normal pace (every few items and at every run end), as
	///   the Disruptor's consumers do: a waiting producer refills a batch at a time and the worker does no
	///   extra work for it. Its wait is bounded by one batch of handlers instead of one.
	/// </summary>
	Batched
}

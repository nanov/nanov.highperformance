namespace Nanov.HighPerformance.Actors;

/// <summary>
///   An actor type: the behaviour shared by every actor of that type, keyed by <typeparamref name="TKey" />.
///   Implement as a <see langword="struct" />. The host copies it into each worker and calls it through a
///   constrained generic, so every hook devirtualizes and inlines; a hook the implementation doesn't need
///   can be left empty and costs nothing.
///   <para>
///     The host keeps each actor's <typeparamref name="TState" /> in memory between <see cref="Load" /> and
///     <see cref="Unload" />. Where state comes from and where it goes is entirely the implementation's
///     business: the host only decides when a hook runs, on its own (a message for a key that isn't in
///     memory triggers <see cref="Load" />) or because it was told to from outside
///     (<c>ActorHost.Load</c> / <c>Save</c> / <c>Unload</c>). All hooks for a key run on the worker that
///     hosts it, in order with its messages, one at a time, and must be synchronous.
///   </para>
/// </summary>
public interface IActor<TKey, TMsg, TState> {
	/// <summary>
	///   Produce the state of <paramref name="key" />, which is not in memory: read a store, a cache, replay a
	///   log, or start empty. If this throws, the error goes to <see cref="OnError" />, the message that
	///   needed the state is skipped, and the key stays unloaded (the next message tries again).
	/// </summary>
	void Load(TKey key, out TState state);

	/// <summary>
	///   Persist the state of <paramref name="key" /> (it stays in memory). Called when told to from outside.
	///   If this throws, the error goes to <see cref="OnError" /> and the state is unchanged.
	/// </summary>
	void Save(TKey key, in TState state);

	/// <summary>
	///   The host is about to drop the state of <paramref name="key" />: on an explicit unload, and for every
	///   actor still in memory on graceful completion. Save it, release what it holds, or ignore it. If this
	///   throws, the error goes to <see cref="OnError" /> and the state stays in memory, so nothing is lost.
	/// </summary>
	void Unload(TKey key, ref TState state);

	/// <summary>
	///   Handle one message for <paramref name="key" />. Must be short: the worker serves every other actor
	///   it hosts. If this throws (fail-stop), the in-memory state is dropped WITHOUT <see cref="Save" /> or
	///   <see cref="Unload" />, since it may be inconsistent, and the error goes to <see cref="OnError" />. The
	///   next message loads the key again.
	/// </summary>
	void Receive(TKey key, ref TState state, in TMsg msg);

	/// <summary>
	///   A hook for <paramref name="key" /> threw. Synchronous. Exceptions thrown from here are swallowed so
	///   the worker keeps serving its other actors.
	/// </summary>
	void OnError(TKey key, Exception error);

	/// <summary>
	///   Opt in to merging (<see cref="BalancedActorHost{TKey, TMsg, TState, TActor}" /> only): when true, a
	///   worker holds back each actor's message for the rest of the run it is draining and folds later
	///   messages for the same actor into it through <see cref="TryMerge" />, so the actor receives one
	///   message instead of many. A JIT-time constant per actor type: false costs nothing.
	/// </summary>
	static virtual bool Merges => false;

	/// <summary>
	///   Fold <paramref name="next" /> into <paramref name="pending" />, both for <paramref name="key" />,
	///   <paramref name="pending" /> sent first: last-wins (<c>pending = next</c>), a sum, or any combine
	///   for which receiving the result equals receiving both in order. Return false to keep them apart:
	///   <paramref name="pending" /> is then received first, and <paramref name="next" /> becomes the
	///   pending message. If it throws, they are kept apart too, and the error goes to <see cref="OnError" />.
	///   <para>
	///     Runs on the worker, or on the dispatcher's thread for messages that wait for a full worker (an
	///     error there is not reported). While an actor is stuck, any number of messages may fold into one and
	///     its producers don't wait, so keep the result bounded: appending to a list here grows without limit.
	///   </para>
	/// </summary>
	static virtual bool TryMerge(TKey key, ref TMsg pending, in TMsg next) => false;
}

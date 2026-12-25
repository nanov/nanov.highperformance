namespace Nanov.HighPerformance.Actors.Internal;

using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Nanov.HighPerformance.Threading.Workers;

internal enum EnvelopeKind : byte {
	Message,
	Load,
	Save,
	Unload,
	Moved // nothing to do: the message that was here went to another worker (BalancedActorHost.Rescue)
}

/// <summary>
///   What travels through a worker's ring: a message for one actor, or a state command for it. Field order
///   Key, Kind, Msg packs the one-byte kind next to small keys (16 B instead of 24 B for int key + 8 B msg).
/// </summary>
internal readonly struct Envelope<TKey, TMsg> {
	public readonly TKey Key;
	public readonly EnvelopeKind Kind;
	public readonly TMsg Msg;

	public Envelope(TKey key, EnvelopeKind kind, TMsg msg) {
		Key = key;
		Kind = kind;
		Msg = msg;
	}
}

/// <summary>
///   The actors hosted by one worker: their in-memory state, keyed by actor key. Touched only by that
///   worker's thread, so it needs no locks. The one exception is <see cref="Count" />, published for
///   telemetry on load/unload only.
/// </summary>
internal sealed class ActorTable<TKey, TMsg, TState, TActor>
	where TKey : struct, IEquatable<TKey>
	where TActor : struct, IActor<TKey, TMsg, TState> {
	private readonly Dictionary<TKey, TState> _states = new();
	private TActor _actor; // mutable struct — calls go through this field
	private int _count;

	public ActorTable(TActor actor) => _actor = actor;

	public int Count => Volatile.Read(ref _count);

	// Hot path: a message for a resident actor is one map lookup returning a ref into the entry (no copy,
	// no allocation) and the Receive call. Everything else (load, commands, failures) is out of line. The
	// try/catch is here, not in the worker, so a failure is attributed to the envelope's own key.
	public void Handle(in Envelope<TKey, TMsg> envelope) {
		if (envelope.Kind != EnvelopeKind.Message) {
			Command(envelope.Key, envelope.Kind);
			return;
		}

		try {
			ref TState state = ref CollectionsMarshal.GetValueRefOrNullRef(_states, envelope.Key);
			if (Unsafe.IsNullRef(ref state)) {
				state = ref Activate(envelope.Key);
				if (Unsafe.IsNullRef(ref state)) return; // Load failed: reported, message skipped
			}

			_actor.Receive(envelope.Key, ref state, in envelope.Msg);
		}
		catch (Exception ex) {
			// Fail-stop: the state may be half-updated, so drop it without Save/Unload.
			Drop(envelope.Key);
			Report(envelope.Key, ex);
		}
	}

	// Graceful completion: hand every resident actor to Unload. One that fails stays (and is reported).
	public void UnloadAll() {
		if (_states.Count == 0) return;
		var keys = new TKey[_states.Count]; // cold: once per worker at shutdown
		_states.Keys.CopyTo(keys, 0);
		foreach (var key in keys)
			Command(key, EnvelopeKind.Unload);
	}

	// Load the key into a fresh entry. Returns a ref to its state, or a null ref if Load threw (reported,
	// entry removed).
	[MethodImpl(MethodImplOptions.NoInlining)]
	private ref TState Activate(TKey key) {
		// Explicit TState: the API returns TState? (the placeholder default may be null); Load overwrites it.
		ref TState state = ref CollectionsMarshal.GetValueRefOrAddDefault(_states, key, out _)!;
		try {
			_actor.Load(key, out state);
		}
		catch (Exception ex) {
			Drop(key);
			Report(key, ex);
			return ref Unsafe.NullRef<TState>();
		}

		PublishCount();
		return ref state;
	}

	[MethodImpl(MethodImplOptions.NoInlining)]
	private void Command(TKey key, EnvelopeKind kind) {
		ref var state = ref CollectionsMarshal.GetValueRefOrNullRef(_states, key);
		var resident = !Unsafe.IsNullRef(ref state);
		try {
			switch (kind) {
				case EnvelopeKind.Load:
					if (!resident) Activate(key);
					break;
				case EnvelopeKind.Save:
					if (resident) _actor.Save(key, in state);
					break;
				case EnvelopeKind.Unload:
					if (!resident) break;
					_actor.Unload(key, ref state);
					Drop(key); // only after Unload succeeded: a failed Unload keeps the state
					break;
			}
		}
		catch (Exception ex) {
			Report(key, ex);
		}
	}

	private void Drop(TKey key) {
		if (_states.Remove(key)) PublishCount();
	}

	private void Report(TKey key, Exception error) {
		try {
			_actor.OnError(key, error);
		}
		catch {
			// OnError must not take the worker (and every actor it hosts) down.
		}
	}

	private void PublishCount() => Volatile.Write(ref _count, _states.Count);
}

/// <summary>Adapts an <see cref="ActorTable{TKey, TMsg, TState, TActor}" /> to the worker's struct-handler contract.</summary>
internal readonly struct HostHandler<TKey, TMsg, TState, TActor> : IWorkerHandler<Envelope<TKey, TMsg>>
	where TKey : struct, IEquatable<TKey>
	where TActor : struct, IActor<TKey, TMsg, TState> {
	private readonly ActorTable<TKey, TMsg, TState, TActor> _table;

	public HostHandler(ActorTable<TKey, TMsg, TState, TActor> table) => _table = table;

	[MethodImpl(MethodImplOptions.AggressiveInlining)]
	public void Handle(Envelope<TKey, TMsg> item) => _table.Handle(in item);

	public void OnBatchEnd() { }

	// ActorTable catches and reports every actor failure itself; nothing reaches here.
	public void OnError(Exception error) { }

	// Graceful completion (null) unloads every resident actor; a hard stop (cancel / Dispose) just drops.
	public void OnCompleted(Exception? error) {
		if (error is null) _table.UnloadAll();
	}
}

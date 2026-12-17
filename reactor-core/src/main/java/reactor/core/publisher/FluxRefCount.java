/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.Consumer;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscription;

import reactor.core.CoreSubscriber;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.Fuseable;
import reactor.core.Scannable;

/**
 * Connects to the underlying Flux once the given number of Subscribers subscribed
 * to it and disconnects once all Subscribers cancelled their Subscriptions.
 *
 * @param <T> the value type
 * @see <a href="https://github.com/reactor/reactive-streams-commons">Reactive-Streams-Commons</a>
 */
final class FluxRefCount<T> extends Flux<T> implements Scannable, Fuseable {

	final ConnectableFlux<? extends T> source;
	
	final int n;

	@Nullable RefCountMonitor<T> connection;

	// the RefCountMonitor that connected most recently, which can differ from connection
	// once that one terminated
	@Nullable RefCountMonitor<T> lastConnected;

	FluxRefCount(ConnectableFlux<? extends T> source, int n) {
		if (n <= 0) {
			throw new IllegalArgumentException("n > 0 required but it was " + n);
		}
		this.source = ConnectableFlux.from(Objects.requireNonNull(source, "source"));
		this.n = n;
	}

	@Override
	public int getPrefetch() {
		return source.getPrefetch();
	}

	@Override
	public void subscribe(CoreSubscriber<? super T> actual) {
		RefCountMonitor<T> conn;
		RefCountInner<T> inner = new RefCountInner<>(actual);

		// This call assumes that inner.onSubscribe(Subscription) is delivered
		// synchronously, because later inner.setRefCountMonitor() triggers the actual
		// Subscriber to request.
		source.subscribe(inner);

		if (inner.hasTerminated()) {
			// The subscriber received a terminal signal while it subscribed, for example
			// one that replay(0) keeps. It takes part in no connection, so it neither
			// counts nor connects the source.
			inner.terminateWithoutConnection();
			return;
		}

		boolean connect = false;
		synchronized (this) {
			conn = connection;
			if (conn == null || conn.isTerminated()) {
				conn = new RefCountMonitor<>(this);
				connection = conn;
			}

			long c = conn.subscribers;
			conn.subscribers = c + 1;
			if (!conn.connected && c + 1 == n) {
				connect = true;
				conn.connected = true;
				lastConnected = conn;
			}
		}

		inner.setRefCountMonitor(conn);

		if (connect) {
			// Until source.connect() hands over the Disposable that disconnects the source,
			// DISCONNECT holds this placeholder. If all subscribers leave in the
			// meantime, disconnecting can only dispose the placeholder.
			Disposable.Swap connecting = Disposables.swap();
			if (!RefCountMonitor.DISCONNECT.compareAndSet(conn, null, connecting)) {
				// all subscribers left before connecting (e.g. cancelled inside onSubscribe),
				// so the source is not connected at all
				return;
			}
			source.connect(conn);
			// d is what accept() stored. Handing it to the placeholder means:
			// - no disconnect happened: nothing else uses the placeholder, so this does
			//   nothing, a later disconnect disposes d directly
			// - a disconnect happened after accept(): it already disposed the source and d is
			//   only the marker it left behind, so this does nothing
			// - a disconnect disposed the placeholder before accept(): this disposes d now
			// This is not done in accept() because connect() calls it before subscribing to
			// the source, and disconnecting that early would fail other subscribers already
			// attached to the source.
			// The source hands out its current connection to whoever connects, so once a
			// newer RefCountMonitor exists or started connecting, d belongs to it and must
			// be left alone.
			synchronized (this) {
				Disposable d = RefCountMonitor.DISCONNECT.get(conn);
				RefCountMonitor<T> current = connection;
				if (d != connecting && lastConnected == conn && (current == null || current == conn)) {
					connecting.replace(d);
				}
			}
		}
	}

	void cancel(RefCountMonitor rc) {
		synchronized (this) {
			if (rc.terminated) {
				return;
			}
			long c = rc.subscribers - 1;
			rc.subscribers = c;
			if (c != 0L || !rc.connected) {
				return;
			}
			if (rc == connection) {
				connection = null;
				Disposable dispose = RefCountMonitor.DISCONNECT.getAndSet(rc, Disposables.disposed());
				if (dispose != null) {
					dispose.dispose();
				}
			}
		}
	}

	void terminated(RefCountMonitor rc) {
		synchronized (this) {
			if (!rc.terminated) {
				rc.terminated = true;
				// a newer connection can replace rc once its source terminated, before the
				// subscribers of rc report the termination
				if (connection == rc) {
					connection = null;
				}
			}
		}
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.PREFETCH) return getPrefetch();
		if (key == Attr.PARENT) return source;
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		if (key == InternalProducerAttr.INSTANCE) return true;

		return null;
	}

	static final class RefCountMonitor<T> implements Consumer<Disposable> {

		final FluxRefCount<? extends T> parent;

		long subscribers;

		boolean terminated;
		boolean connected;

		volatile @Nullable Disposable disconnect;

		@SuppressWarnings("rawtypes")
		static final AtomicReferenceFieldUpdater<RefCountMonitor, @Nullable Disposable> DISCONNECT =
				AtomicReferenceFieldUpdater.newUpdater(RefCountMonitor.class, Disposable.class, "disconnect");

		RefCountMonitor(FluxRefCount<? extends T> parent) {
			this.parent = parent;
		}

		@Override
		public void accept(Disposable r) {
			OperatorDisposables.replace(DISCONNECT, this, r);
		}

		// The source can terminate before any subscriber reports it. A subscriber that
		// joins in between must start a new connection instead of joining this one.
		boolean isTerminated() {
			Disposable d = disconnect;
			return terminated || (d != null && d.isDisposed());
		}

		void innerCancelled() {
			parent.cancel(this);
		}
		
		void upstreamFinished() {
			parent.terminated(this);
		}
	}

	static final class RefCountInner<T>
			implements QueueSubscription<T>, InnerOperator<T, T> {

		final CoreSubscriber<? super T> actual;

		@Nullable RefCountMonitor<T> connection;

		@SuppressWarnings("NotNullFieldNotInitialized") // s is set in onSubscribe
		Subscription s;

		@Nullable QueueSubscription<T> qs;

		@Nullable Throwable error;


		static final int MONITOR_SET_FLAG = 0b0010_0000_0000_0000_0000_0000_0000_0000;
		static final int TERMINATED_FLAG  = 0b0100_0000_0000_0000_0000_0000_0000_0000;
		static final int CANCELLED_FLAG   = 0b1000_0000_0000_0000_0000_0000_0000_0000;

		volatile int state;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<RefCountInner> STATE =
				AtomicIntegerFieldUpdater.newUpdater(RefCountInner.class, "state");

		RefCountInner(CoreSubscriber<? super T> actual) {
			this.actual = actual;
		}

		@Override
		public @Nullable Object scanUnsafe(Attr key) {
			if (key == Attr.PARENT) return s;
			if (key == Attr.TERMINATED) return isTerminated(state);
			if (key == Attr.CANCELLED) return isCancelled(state);
			if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;

			return InnerOperator.super.scanUnsafe(key);
		}

		@Override
		public void onSubscribe(Subscription s) {
			if (Operators.validate(this.s, s)) {
				this.s = s;
			}
		}

		boolean hasTerminated() {
			return isTerminated(this.state);
		}

		// Delivers the terminal signal received before this subscriber joined a connection.
		void terminateWithoutConnection() {
			this.actual.onSubscribe(this);
			Throwable e = this.error;
			if (e != null) {
				this.actual.onError(e);
			}
			else {
				this.actual.onComplete();
			}
		}

		void setRefCountMonitor(RefCountMonitor<T> connection) {
			this.connection = connection;
			this.actual.onSubscribe(this);

			for (;;) {
				int previousState = this.state;

				if (isCancelled(previousState)) {
					return;
				}

				if (isTerminated(previousState)) {
					connection.upstreamFinished();
					Throwable e = this.error;
					if (e != null) {
						this.actual.onError(e);
					}
					else {
						this.actual.onComplete();
					}
					return;
				}

				if (STATE.compareAndSet(this, previousState, previousState | MONITOR_SET_FLAG)) {
					return;
				}
			}
		}

		@Override
		public void onNext(T t) {
			actual.onNext(t);
		}

		@Override
		public void onError(Throwable t) {
			this.error = t;
			for (;;) {
				int previousState = this.state;

				if (isTerminated(previousState) || isCancelled(previousState)) {
					Operators.onErrorDropped(t, actual.currentContext());
					return;
				}

				if (STATE.compareAndSet(this, previousState, previousState | TERMINATED_FLAG)) {
					if (isMonitorSet(previousState)) {
						assert connection != null : "isMonitorSet check guarantees connection is not null";
						connection.upstreamFinished();
						actual.onError(t);
					}
					return;
				}
			}
		}

		@Override
		public void onComplete() {
			for (;;) {
				int previousState = this.state;

				if (isTerminated(previousState) || isCancelled(previousState)) {
					return;
				}

				if (STATE.compareAndSet(this, previousState, previousState | TERMINATED_FLAG)) {
					if (isMonitorSet(previousState)) {
						assert connection != null : "isMonitorSet check guarantees connection is not null";
						connection.upstreamFinished();
						actual.onComplete();
					}
					return;
				}
			}
		}

		@Override
		public void request(long n) {
			s.request(n);
		}

		@Override
		public void cancel() {
			s.cancel();

			for (;;) {
				int previousState = this.state;

				if (isTerminated(previousState) || isCancelled(previousState)) {
					return;
				}

				if (STATE.compareAndSet(this, previousState, previousState | CANCELLED_FLAG)) {
					// connection is written before actual.onSubscribe in setRefCountMonitor,
					// so it is visible to whoever received the subscription and cancels.
					assert connection != null : "connection must not be null when cancelling";
					connection.innerCancelled();
					return;
				}
			}
		}

		@Override
		public CoreSubscriber<? super T> actual() {
			return actual;
		}

		@Override
		@SuppressWarnings("unchecked")
		public int requestFusion(int requestedMode) {
			if(s instanceof QueueSubscription){
				qs = (QueueSubscription<T>)s;
				return qs.requestFusion(requestedMode);
			}
			return Fuseable.NONE;
		}

		@Override
		public @Nullable T poll() {
			assert qs != null : "Queue interface is only used when qs is not null";
			return qs.poll();
		}

		@Override
		public int size() {
			assert qs != null : "Queue interface is only used when qs is not null";
			return qs.size();
		}

		@Override
		public boolean isEmpty() {
			assert qs != null : "Queue interface is only used when qs is not null";
			return qs.isEmpty();
		}

		@Override
		public void clear() {
			assert qs != null : "Queue interface is only used when qs is not null";
			qs.clear();
		}


		static boolean isTerminated(int state) {
			return (state & TERMINATED_FLAG) == TERMINATED_FLAG;
		}

		static boolean isCancelled(int state) {
			return (state & CANCELLED_FLAG) == CANCELLED_FLAG;
		}

		static boolean isMonitorSet(int state) {
			return (state & MONITOR_SET_FLAG) == MONITOR_SET_FLAG;
		}
	}
}

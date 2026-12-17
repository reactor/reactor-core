/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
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
import reactor.core.scheduler.Scheduler;

/**
 * @author Simon Baslé
 * @author David Karnok
 */
//adapted from RxJava2Extensions: https://github.com/akarnokd/RxJava2Extensions/blob/master/src/main/java/hu/akarnokd/rxjava2/operators/FlowableRefCountTimeout.java
final class FluxRefCountGrace<T> extends Flux<T> implements Scannable, Fuseable {

	final ConnectableFlux<T> source;
	final int                n;
	final Duration           gracePeriod;
	final Scheduler          scheduler;

	@Nullable RefConnection connection;

	// the RefConnection that connected most recently, which can differ from connection
	// once that one terminated
	@Nullable RefConnection lastConnected;

	FluxRefCountGrace(ConnectableFlux<T> source, int n, Duration gracePeriod, Scheduler scheduler) {
		this.source = ConnectableFlux.from(Objects.requireNonNull(source, "source"));
		this.n = n;
		this.gracePeriod = gracePeriod;
		this.scheduler = scheduler;
	}


	@Override
	public int getPrefetch() {
		return source.getPrefetch();
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.PREFETCH) return getPrefetch();
		if (key == Attr.PARENT) return source;
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		if (key == InternalProducerAttr.INSTANCE) return true;

		return null;
	}

	@Override
	public void subscribe(CoreSubscriber<? super T> actual) {
		RefConnection conn;
		RefCountInner<T> inner = new RefCountInner<>(actual, this);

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
				conn = new RefConnection(this);
				connection = conn;
			}

			long c = conn.subscriberCount;
			if (c == 0L && conn.timer != null) {
				conn.timer.dispose();
			}
			conn.subscriberCount = c + 1;
			if (!conn.connected && c + 1 == n) {
				connect = true;
				conn.connected = true;
				lastConnected = conn;
			}
		}

		inner.setRefConnection(conn);

		if (connect) {
			// Until source.connect() hands over the Disposable that disconnects the source,
			// SOURCE_DISCONNECTOR holds this placeholder. If all subscribers leave in the
			// meantime, disconnecting can only dispose the placeholder.
			Disposable.Swap connecting = Disposables.swap();
			if (!RefConnection.SOURCE_DISCONNECTOR.compareAndSet(conn, null, connecting)) {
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
			// - a disconnect took the placeholder but hasn't disposed it yet: d is kept in the
			//   placeholder and gets disposed together with it
			// This is not done in accept() because connect() calls it before subscribing to
			// the source, and disconnecting that early would fail other subscribers already
			// attached to the source.
			// The source hands out its current connection to whoever connects, so once a
			// newer RefConnection exists or started connecting, d belongs to it and must be
			// left alone.
			synchronized (this) {
				Disposable d = RefConnection.SOURCE_DISCONNECTOR.get(conn);
				RefConnection current = connection;
				if (d != connecting && lastConnected == conn && (current == null || current == conn)) {
					connecting.replace(d);
				}
			}
		}
	}

	void cancel(RefConnection rc) {
		synchronized (this) {
			if (rc.terminated) {
				return;
			}
			long c = rc.subscriberCount - 1;
			rc.subscriberCount = c;
			if (c != 0L || !rc.connected) {
				return;
			}
			if (!gracePeriod.isZero()) {
				Disposable.Swap sd = Disposables.swap();
				rc.timer = sd;
				sd.replace(scheduler.schedule(rc, gracePeriod.toNanos(), TimeUnit.NANOSECONDS));
			}
			else if (rc == connection) {
				//emulate what a timeout would do without getting out of sync block
				//capture the disposable for later disposal
				connection = null;
				Disposable dispose = RefConnection.SOURCE_DISCONNECTOR.getAndSet(rc,
						Disposables.disposed());
				if (dispose != null) {
					dispose.dispose();
				}
			}
		}
	}

	void terminated(RefConnection rc) {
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

	void timeout(RefConnection rc) {
		Disposable dispose = null;
		synchronized (this) {
			if (rc.subscriberCount == 0 && rc == connection) {
				connection = null;
				dispose = RefConnection.SOURCE_DISCONNECTOR.getAndSet(rc, Disposables.disposed());
			}
		}
		if (dispose != null) {
			dispose.dispose();
		}
	}

	static final class RefConnection implements Runnable, Consumer<Disposable> {

		final FluxRefCountGrace<?> parent;

		@Nullable Disposable timer;

		long       subscriberCount;
		boolean    connected;
		boolean    terminated;

		volatile @Nullable Disposable sourceDisconnector;

		static final AtomicReferenceFieldUpdater<RefConnection, @Nullable Disposable> SOURCE_DISCONNECTOR =
				AtomicReferenceFieldUpdater.newUpdater(RefConnection.class, Disposable.class, "sourceDisconnector");

		RefConnection(FluxRefCountGrace<?> parent) {
			this.parent = parent;
		}

		/**
		 * Indicates whether the RefConnection is terminated OR the source's connection has been disposed
		 * @return true if the connection can be considered as terminated, either by this operator or by the source
		 */
		boolean isTerminated() {
			Disposable sd = sourceDisconnector;
			return terminated || (sd != null && sd.isDisposed());
		}

		@Override
		public void run() {
			parent.timeout(this);
		}

		@Override
		public void accept(Disposable t) {
			OperatorDisposables.replace(SOURCE_DISCONNECTOR, this, t);
		}
	}

	static final class RefCountInner<T> implements QueueSubscription<T>, InnerOperator<T, T> {

		final CoreSubscriber<? super T> actual;

		final FluxRefCountGrace<T> parent;

		@Nullable RefConnection connection;

		@SuppressWarnings("NotNullFieldNotInitialized") // s initialized in onSubscribe
		Subscription s;

		@SuppressWarnings("NotNullFieldNotInitialized") // qs initialized in fusion mode
		QueueSubscription<T> qs;

		@Nullable Throwable error;

		static final int MONITOR_SET_FLAG = 0b0010_0000_0000_0000_0000_0000_0000_0000;
		static final int TERMINATED_FLAG  = 0b0100_0000_0000_0000_0000_0000_0000_0000;
		static final int CANCELLED_FLAG   = 0b1000_0000_0000_0000_0000_0000_0000_0000;

		volatile int state; //used to guard against doubly terminating subscribers (e.g. double cancel)
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<RefCountInner> STATE =
				AtomicIntegerFieldUpdater.newUpdater(RefCountInner.class, "state");

		RefCountInner(CoreSubscriber<? super T> actual, FluxRefCountGrace<T> parent) {
			this.actual = actual;
			this.parent = parent;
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

		void setRefConnection(RefConnection connection) {
			this.connection = connection;
			this.actual.onSubscribe(this);

			for (;;) {
				int previousState = this.state;

				if (isCancelled(previousState)) {
					return;
				}

				if (isTerminated(previousState)) {
					this.parent.terminated(connection);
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
						assert connection != null : "connection must not be null when monitor is set";
						this.parent.terminated(connection);
						this.actual.onError(t);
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
						assert connection != null : "connection must not be null when monitor is set";
						this.parent.terminated(connection);
						this.actual.onComplete();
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
					// connection is written before actual.onSubscribe in setRefConnection,
					// so it is visible to whoever received the subscription and cancels.
					assert connection != null : "connection must not be null when cancelling";
					parent.cancel(connection);
					return;
				}
			}
		}

		@Override
		public void onSubscribe(Subscription s) {
			if (Operators.validate(this.s, s)) {
				this.s = s;
			}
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
			return qs.poll();
		}

		@Override
		public int size() {
			return qs.size();
		}

		@Override
		public boolean isEmpty() {
			return qs.isEmpty();
		}

		@Override
		public void clear() {
			qs.clear();
		}

		@Override
		public CoreSubscriber<? super T> actual() {
			return actual;
		}

		@Override
		public @Nullable Object scanUnsafe(Attr key) {
			if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
			if (key == Attr.PARENT) return s;
			if (key == Attr.TERMINATED) return isTerminated(state);
			if (key == Attr.CANCELLED) return isCancelled(state);

			return InnerOperator.super.scanUnsafe(key);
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

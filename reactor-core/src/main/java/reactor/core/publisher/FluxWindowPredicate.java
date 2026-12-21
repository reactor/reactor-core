/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.stream.Stream;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.Disposable;
import reactor.core.Exceptions;
import reactor.core.Fuseable;
import reactor.core.Scannable;
import reactor.core.publisher.FluxBufferPredicate.Mode;
import reactor.util.context.Context;

import static reactor.core.Exceptions.wrapSource;

/**
 * Cut a sequence into non-overlapping windows where each window boundary is determined by
 * a {@link Predicate} on the values. The predicate can be used in several modes:
 * <ul>
 * <li>{@code Until}: A new window starts when the predicate returns true. The
 * element that just matched the predicate is the last in the previous window, and the
 * windows are not emitted before an inner element is pushed.</li>
 * <li>{@code UntilOther}: A new window starts when the predicate returns true. The
 * element that just matched the predicate is the first in the new window, which is
 * emitted immediately.</li>
 * <li>{@code While}: A new window starts when the predicate stops matching. The
 * non-matching elements that delimit each window are simply discarded, and the
 * windows are not emitted before an inner element is pushed</li>
 * </ul>
 *
 * @param <T> the source and window value type
 *
 * @see <a href="https://github.com/reactor/reactive-streams-commons">Reactive-Streams-Commons</a>
 */
final class FluxWindowPredicate<T> extends InternalFluxOperator<T, Flux<T>>
		implements Fuseable{

	final Supplier<? extends Queue<T>> groupQueueSupplier;

	final Supplier<? extends Queue<Flux<T>>> mainQueueSupplier;

	final Mode mode;

	final Predicate<? super T> predicate;

	final int prefetch;

	FluxWindowPredicate(Flux<? extends T> source,
			Supplier<? extends Queue<Flux<T>>> mainQueueSupplier,
			Supplier<? extends Queue<T>> groupQueueSupplier,
			int prefetch,
			Predicate<? super T> predicate,
			Mode mode) {
		super(Flux.from(source));
		if (prefetch <= 0) {
			throw new IllegalArgumentException("prefetch > 0 required but it was " + prefetch);
		}
		this.predicate = Objects.requireNonNull(predicate, "predicate");
		this.mainQueueSupplier =
				Objects.requireNonNull(mainQueueSupplier, "mainQueueSupplier");
		this.groupQueueSupplier =
				Objects.requireNonNull(groupQueueSupplier, "groupQueueSupplier");
		this.mode = mode;
		this.prefetch = prefetch;
	}

	@Override
	public CoreSubscriber<? super T> subscribeOrReturn(CoreSubscriber<? super Flux<T>> actual) {
		return new WindowPredicateMain<>(actual,
				mainQueueSupplier.get(),
				groupQueueSupplier,
				prefetch,
				predicate,
				mode);
	}

	@Override
	public int getPrefetch() {
		return prefetch;
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		return super.scanUnsafe(key);
	}

	static final class WindowPredicateMain<T>
			implements Fuseable.QueueSubscription<Flux<T>>,
			           InnerOperator<T, Flux<T>> {

		final CoreSubscriber<? super Flux<T>> actual;
		final Context                         ctx;
		final Context                         discardContext;

		final Supplier<? extends Queue<T>> groupQueueSupplier;

		final Mode mode;

		final Predicate<? super T> predicate;

		final int prefetch;

		final Queue<Flux<T>> queue;

		@Nullable WindowFlux<T> window;

		volatile int wip;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<WindowPredicateMain> WIP =
				AtomicIntegerFieldUpdater.newUpdater(WindowPredicateMain.class, "wip");

		volatile long requested;
		@SuppressWarnings("rawtypes")
		static final AtomicLongFieldUpdater<WindowPredicateMain> REQUESTED =
				AtomicLongFieldUpdater.newUpdater(WindowPredicateMain.class, "requested");

		volatile boolean   done;

		volatile @Nullable Throwable error;

		@SuppressWarnings("rawtypes")
		static final AtomicReferenceFieldUpdater<WindowPredicateMain, @Nullable Throwable> ERROR =
				AtomicReferenceFieldUpdater.newUpdater(WindowPredicateMain.class,
						Throwable.class,
						"error");

		volatile int cancelled;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<WindowPredicateMain> CANCELLED =
				AtomicIntegerFieldUpdater.newUpdater(WindowPredicateMain.class,
						"cancelled");

		volatile int windowCount;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<WindowPredicateMain> WINDOW_COUNT =
				AtomicIntegerFieldUpdater.newUpdater(WindowPredicateMain.class, "windowCount");

		@SuppressWarnings("NotNullFieldNotInitialized") // s initialized in onSubscribe
		Subscription s;

		volatile boolean outputFused;

		WindowPredicateMain(CoreSubscriber<? super Flux<T>> actual,
				Queue<Flux<T>> queue,
				Supplier<? extends Queue<T>> groupQueueSupplier,
				int prefetch,
				Predicate<? super T> predicate,
				Mode mode) {
			this.actual = actual;
			this.ctx = actual.currentContext();
			this.discardContext = Operators.discardHookOnly(ctx);
			this.queue = queue;
			this.groupQueueSupplier = groupQueueSupplier;
			this.prefetch = prefetch;
			this.predicate = predicate;
			this.mode = mode;
			WINDOW_COUNT.lazySet(this, 2);
			initializeWindow();
		}

		@Override
		public void onSubscribe(Subscription s) {
			if (Operators.validate(this.s, s)) {
				this.s = s;
				actual.onSubscribe(this);
				if (cancelled == 0) {
					s.request(Operators.unboundedOrPrefetch(prefetch));
				}
			}
		}

		void initializeWindow() {
			WindowFlux<T> g = new WindowFlux<>(
					groupQueueSupplier.get(),
					this);
			window = g;
		}

		@Nullable WindowFlux<T> newWindowDeferred() {
			// if the main is cancelled, don't create new groups
			if (cancelled == 0) {
				WINDOW_COUNT.getAndIncrement(this);

				WindowFlux<T> g = new WindowFlux<>(groupQueueSupplier.get(), this);
				window = g;
				return g;
			}
			return null;
		}

		@Override
		public void onNext(T t) {
			if (done) {
				Operators.onNextDropped(t, ctx);
				return;
			}
			WindowFlux<T> g = window;

			if (g == null) {
				// The main is cancelled and its last window has terminated, so the
				// upstream is cancelled too and t was already in flight.
				Operators.onDiscard(t, ctx);
				return;
			}

			boolean match;
			try {
				match = predicate.test(t);
			}
			catch (Throwable e) {
				onError(Operators.onOperatorError(s, e, t, ctx));
				return;
			}


			if (!handleDeferredWindow(g, t)) {
				return;
			}
			drain();

			if (mode == Mode.UNTIL && match) {
				if(g.cancelled) {
					// so it's consistent with the previously discarded elements when (mode == UNTIL && !match) was satisfied
					Operators.onDiscard(t, ctx);
					s.request(1);
				} else {
					g.onNext(t);
				}
				g.onComplete();
				newWindowDeferred();
				s.request(1);
			}
			else if (mode == Mode.UNTIL_CUT_BEFORE && match) {
				g.onComplete();
				g = newWindowDeferred();
				if (g != null) {
					g.onNext(t);
					handleDeferredWindow(g, t);
					drain();
				}
				else {
					// the main is cancelled, so no window opens for t
					Operators.onDiscard(t, ctx);
				}
			}
			else if (mode == Mode.WHILE && !match) {
				g.onComplete();
				newWindowDeferred();
				Operators.onDiscard(t, ctx);
				//compensate for the dropped delimiter
				s.request(1);
			}
			else if(g.cancelled) {
				Operators.onDiscard(t, ctx);
				s.request(1);
			}
			else {
				g.onNext(t);
			}
		}

		boolean handleDeferredWindow(@Nullable WindowFlux<T> window, T signal) {
			if (window != null && window.deferred) {
				window.deferred = false;
				if (!queue.offer(window)) {
					onError(Operators.onOperatorError(this,
							Exceptions.failWithOverflow(Exceptions.BACKPRESSURE_ERROR_QUEUE_FULL),
							signal,
							ctx));
					return false;
				}
			}
			return true;
		}

		@Override
		public void onError(Throwable t) {
			if (Exceptions.addThrowable(ERROR, this, t)) {
				done = true;
				cleanup();
				drain();
			}
			else {
				Operators.onErrorDropped(t, ctx);
			}
		}

		@Override
		public void onComplete() {
			if(done) {
				return;
			}
			cleanup();

			WindowFlux<T> g = window;
			if (g != null) {
				g.onComplete();
			}
			window = null;
			done = true;
			WINDOW_COUNT.decrementAndGet(this);
			drain();
		}

		void cleanup() {
			// necessary cleanup if predicate contains a state
			if (predicate instanceof Disposable) {
				((Disposable) predicate).dispose();
			}
		}

		@Override
		public @Nullable Object scanUnsafe(Attr key) {
			if (key == Attr.PARENT) return s;
			if (key == Attr.CANCELLED) return cancelled == 1;
			if (key == Attr.PREFETCH) return prefetch;
			if (key == Attr.TERMINATED) return done;
			if (key == Attr.BUFFERED) return queue.size();
			if (key == Attr.ERROR) return error;
			if (key == Attr.REQUESTED_FROM_DOWNSTREAM) return requested;
			if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;

			return InnerOperator.super.scanUnsafe(key);
		}

		@Override
		public Stream<? extends Scannable> inners() {
			return  window == null ? Stream.empty() : Stream.of(window);
		}

		@Override
		public CoreSubscriber<? super Flux<T>> actual() {
			return actual;
		}

		void signalAsyncError() {
			Throwable e = Exceptions.terminate(ERROR, this);
			assert e != null;
			windowCount = 0;
			WindowFlux<T> g = window;
			if (g != null) {
				g.onError(wrapSource(e));
			}
			actual.onError(e);
			window = null;
		}

		@Override
		public void request(long n) {
			if (Operators.validate(n)) {
				Operators.addCap(REQUESTED, this, n);
				drain();
			}
		}

		@Override
		public void cancel() {
			if (CANCELLED.compareAndSet(this, 0, 1)) {
				if (WINDOW_COUNT.decrementAndGet(this) == 0) {
					s.cancel();
					cleanup();
				}
				else if (!outputFused) {
					if (WIP.getAndIncrement(this) == 0) {
						// remove queued up but unobservable groups from the mapping
						cancelUnemittedWindows(queue);

						if (WIP.decrementAndGet(this) == 0) {
							if (!done && WINDOW_COUNT.get(this) == 0) {
								s.cancel();
								cleanup();
							}
							else {
								CANCELLED.set(this, 2);
							}
							return;
						}

						CANCELLED.set(this, 2); //in flight windows might get cancelled still

						drainLoop();
					}
				}
			}
			else if (CANCELLED.get(this) == 2) {
				//no new window should have been created
				if (WINDOW_COUNT.get(this) == 0) {
					s.cancel();
					cleanup();
				}
				//next one to call cancel in state 2 that decrements to 0 will cancel outer
			}
		}

		void groupTerminated() {
			if (windowCount == 0) {
				return;
			}
			window = null;
			if (WINDOW_COUNT.decrementAndGet(this) == 0) {
				s.cancel();
				cleanup();
			}
		}

		void drain() {
			if (WIP.getAndIncrement(this) != 0) {
				return;
			}

			if (outputFused) {
				drainFused();
			}
			else {
				drainLoop();
			}
		}

		void drainFused() {
			int missed = 1;

			final Subscriber<? super Flux<T>> a = actual;
			final Queue<Flux<T>> q = queue;

			for (; ; ) {

				if (cancelled != 0) {
					clear();
					return;
				}

				boolean d = done;

				a.onNext(null);

				if (d) {
					Throwable ex = error;
					if (ex != null) {
						signalAsyncError();
					}
					else {
						a.onComplete();
					}
					return;
				}

				missed = WIP.addAndGet(this, -missed);
				if (missed == 0) {
					break;
				}
			}
		}

		void drainLoop() {

			int missed = 1;

			Subscriber<? super Flux<T>> a = actual;
			Queue<Flux<T>> q = queue;

			for (; ; ) {

				long r = requested;
				long e = 0L;

				while (e != r) {
					boolean d = done;
					Flux<T> v = q.poll();
					boolean empty = v == null;

					if (cancelled != 0) {
						// v has left the queue, so cancelUnemittedWindows does not reach it
						if (v != null) {
							((WindowFlux<T>) v).cancel();
						}
						break;
					}

					if (checkTerminated(d, empty, a, q)) {
						return;
					}

					if (empty) {
						break;
					}

					a.onNext(v);

					e++;
				}

				if (cancelled != 0) {
					// The loop goes on after cancellation, so that a window queued later
					// is cancelled too.
					cancelUnemittedWindows(q);
				}
				else {
					if (e == r) {
						if (checkTerminated(done, q.isEmpty(), a, q)) {
							return;
						}
					}

					if (e != 0L) {

						s.request(e);

						if (r != Long.MAX_VALUE) {
							REQUESTED.addAndGet(this, -e);
						}
					}
				}

				missed = WIP.addAndGet(this, -missed);
				if (missed == 0) {
					break;
				}
			}
		}

		boolean checkTerminated(boolean d,
				boolean empty,
				Subscriber<?> a,
				Queue<Flux<T>> q) {

			if (d) {
				Throwable e = error;
				if (e != null && e != Exceptions.TERMINATED) {
					cancelUnemittedWindows(q);
					signalAsyncError();
					return true;
				}
				else if (empty) {
					a.onComplete();
					return true;
				}
			}

			return false;
		}

		void cancelUnemittedWindows(Queue<Flux<T>> q) {
			// A window that has not reached the subscriber holds a share of the window
			// count, and the queued ones hold elements too. Only its cancellation releases
			// both.
			WindowFlux<T> deferred = window;
			Flux<T> w;
			while ((w = q.poll()) != null) {
				((WindowFlux<T>) w).cancel();
			}
			if (deferred != null && deferred.deferred) {
				deferred.cancel();
			}
		}

		@Override
		public @Nullable Flux<T> poll() {
			return queue.poll();
		}

		@Override
		public int size() {
			return queue.size();
		}

		@Override
		public boolean isEmpty() {
			return queue.isEmpty();
		}

		@Override
		public void clear() {
			cancelUnemittedWindows(queue);
		}

		@Override
		public int requestFusion(int requestedMode) {
			if ((requestedMode & Fuseable.ASYNC) != 0) {
				outputFused = true;
				return Fuseable.ASYNC;
			}
			return Fuseable.NONE;
		}
	}

	static final class WindowFlux<T> extends Flux<T>
			implements Fuseable, Fuseable.QueueSubscription<T>, InnerOperator<T, T>, Operators.DiscardableInner {

		boolean shared;

		final Queue<T> queue;

		volatile @Nullable WindowPredicateMain<T> parent;

		@SuppressWarnings("rawtypes")
		static final AtomicReferenceFieldUpdater<WindowFlux, @Nullable WindowPredicateMain>
				PARENT = AtomicReferenceFieldUpdater.newUpdater(WindowFlux.class,
				WindowPredicateMain.class,
				"parent");

		volatile boolean done;

		@Nullable Throwable error;

		volatile @Nullable CoreSubscriber<? super T> actual;

		@SuppressWarnings("rawtypes")
		static final AtomicReferenceFieldUpdater<WindowFlux, CoreSubscriber> ACTUAL =
				AtomicReferenceFieldUpdater.newUpdater(WindowFlux.class,
						CoreSubscriber.class,
						"actual");

		// The context of the subscriber, or only the discard hook when there is no
		// subscriber. Until a subscriber arrives, the main that created the window owns
		// its elements, so the discard hook of the main applies.
		volatile Context ctx;

		volatile boolean cancelled;

		volatile int once;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<WindowFlux> ONCE =
				AtomicIntegerFieldUpdater.newUpdater(WindowFlux.class, "once");

		volatile int wip;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<WindowFlux> WIP =
				AtomicIntegerFieldUpdater.newUpdater(WindowFlux.class, "wip");

		volatile long requested;
		@SuppressWarnings("rawtypes")
		static final AtomicLongFieldUpdater<WindowFlux> REQUESTED =
				AtomicLongFieldUpdater.newUpdater(WindowFlux.class, "requested");

		volatile boolean enableOperatorFusion;

		int produced;

		boolean deferred;

		WindowFlux(
				Queue<T> queue,
				WindowPredicateMain<T> parent) {
			this.queue = queue;
			this.parent = parent;
			this.ctx = parent.discardContext;
			this.deferred = true;
		}

		@Override
		public CoreSubscriber<? super T> actual() {
			CoreSubscriber<? super T> a = actual;
			assert a != null : "actual null when accessed";
			return a;
		}

		void propagateTerminate() {
			WindowPredicateMain<T> r = parent;
			if (r != null && PARENT.compareAndSet(this, r, null)) {
				r.groupTerminated();
			}
		}

		void drainRegular() {
			int missed = 1;

			final Queue<T> q = queue;

			for (; ; ) {

				Subscriber<? super T> a = actual;
				long r = requested;
				long e = 0L;

				while (a != null && r != e) {
					boolean d = done;

					T t = q.poll();
					boolean empty = t == null;

					if (cancelled) {
						// t has left the queue, so the discard of the queue does not include it
						Operators.onDiscard(t, ctx);
						break;
					}

					if (checkTerminated(d, empty, a)) {
						return;
					}

					if (empty) {
						break;
					}

					a.onNext(t);

					e++;
				}

				if (cancelled) {
					// The loop goes on after cancellation, so that an element which the
					// main offers later is discarded too.
					if (actual != null) {
						releaseSubscriber();
					}
					Operators.onDiscardQueueWithClear(q, ctx, null);
				}
				else if (a != null) {
					if (r == e) {
						if (checkTerminated(done, q.isEmpty(), a)) {
							return;
						}
					}

					if (e != 0) {
						WindowPredicateMain<T> main = parent;
						if (main != null) {
							main.s.request(e);
						}
						if (r != Long.MAX_VALUE) {
							REQUESTED.addAndGet(this, -e);
						}
					}
				}

				missed = WIP.addAndGet(this, -missed);
				if (missed == 0) {
					break;
				}
			}
		}

		void drainFused(Subscriber<? super T> a) {
			int missed = 1;

			final Queue<T> q = queue;

			for (; ; ) {

				if (cancelled) {
					Operators.onDiscardQueueWithClear(q, ctx, null);
					releaseSubscriber();
					return;
				}

				boolean d = done;

				a.onNext(null);

				if (d) {
					releaseSubscriber();

					Throwable ex = error;
					if (ex != null) {
						a.onError(ex);
					}
					else {
						a.onComplete();
					}
					return;
				}

				missed = WIP.addAndGet(this, -missed);
				if (missed == 0) {
					break;
				}
			}
		}

		void drain() {
			Subscriber<? super T> a = actual;
			if (enableOperatorFusion) {
				if (a != null && WIP.getAndIncrement(this) == 0) {
					drainFused(a);
				}
			}
			// a cancelled window discards its elements also when it has no subscriber
			else if ((a != null || cancelled) && WIP.getAndIncrement(this) == 0) {
				drainRegular();
			}
		}

		void releaseSubscriber() {
			// A fused subscriber can clear the queue after termination, so the discard
			// hook stays.
			ctx = Operators.discardHookOnly(ctx);
			actual = null;
		}

		boolean checkTerminated(boolean d, boolean empty, Subscriber<?> a) {
			if (d && empty) {
				Throwable e = error;
				releaseSubscriber();
				if (e != null) {
					a.onError(e);
				}
				else {
					a.onComplete();
				}
				return true;
			}

			return false;
		}

		public void onNext(T t) {
			Subscriber<? super T> a = actual;

			if (!queue.offer(t)) {
				onError(Operators.onOperatorError(this, Exceptions.failWithOverflow(Exceptions.BACKPRESSURE_ERROR_QUEUE_FULL), t,
						ctx));
				return;
			}
			if (enableOperatorFusion) {
				if (a != null) {
					a.onNext(null); // in op-fusion, onNext(null) is the indicator of more data
				}
			}
			else {
				drain();
			}
		}

		@Override
		public void onSubscribe(Subscription s) {
			//IGNORE
		}

		@Override
		public void onError(Throwable t) {
			error = t;
			done = true;

			propagateTerminate();

			drain();
		}

		@Override
		public void onComplete() {
			done = true;
			propagateTerminate();

			drain();
		}

		@Override
		public void markShared() {
			shared = true;
		}

		@Override
		public void cancelIfUnsubscribed() {
			if (!shared && ONCE.compareAndSet(this, 0, 1)) {
				cancel();
			}
		}

		@Override
		public void subscribe(CoreSubscriber<? super T> actual) {
			if (once == 0 && ONCE.compareAndSet(this, 0, 1)) {
				ctx = actual.currentContext();
				actual.onSubscribe(this);
				ACTUAL.lazySet(this, actual);
				drain();
			}
			else {
				actual.onError(new IllegalStateException(
						"This processor allows only a single Subscriber"));
			}
		}

		@Override
		public void request(long n) {
			if (Operators.validate(n)) {
				Operators.addCap(REQUESTED, this, n);
				drain();
			}
		}

		@Override
		public void cancel() {
			if (cancelled) {
				return;
			}
			cancelled = true;

			WindowPredicateMain<T> r = parent;
			if (r != null &&
					PARENT.compareAndSet(this, r, null)) {

				if (WindowPredicateMain.WINDOW_COUNT.decrementAndGet(r) == 0) {
					// The main has released its own share, so it is cancelled or
					// terminated and only the upstream remains to be cancelled.
					r.s.cancel();
					r.cleanup();
				}
				else {
					r.s.request(1);
				}
			}

			if (!enableOperatorFusion) {
				drain();
			}

		}

		@Override
		public @Nullable T poll() {
			T v = queue.poll();
			if (v != null) {
				produced++;
			}
			else {
				int p = produced;
				if (p != 0) {
					produced = 0;
					WindowPredicateMain<T> main = parent;
					if (main != null) {
						main.s.request(p);
					}
				}
			}
			return v;
		}

		@Override
		public int size() {
			return queue.size();
		}

		@Override
		public boolean isEmpty() {
			return queue.isEmpty();
		}

		@Override
		public void clear() {
			Operators.onDiscardQueueWithClear(queue, ctx, null);
		}

		@Override
		public int requestFusion(int requestedMode) {
			if ((requestedMode & Fuseable.ASYNC) != 0) {
				enableOperatorFusion = true;
				return Fuseable.ASYNC;
			}
			return Fuseable.NONE;
		}

		@Override
		public @Nullable Object scanUnsafe(Attr key) {
			if (key == Attr.PARENT) return parent;
			if (key == Attr.CANCELLED) return cancelled;
			if (key == Attr.TERMINATED) return done;
			if (key == Attr.BUFFERED) return queue == null ? 0 : queue.size();
			if (key == Attr.ERROR) return error;
			if (key == Attr.REQUESTED_FROM_DOWNSTREAM) return requested;
			if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;

			return InnerOperator.super.scanUnsafe(key);
		}
	}

}

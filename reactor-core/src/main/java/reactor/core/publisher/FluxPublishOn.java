/*
 * Copyright (c) 2016-2025 VMware Inc. or its affiliates, All Rights Reserved.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *   https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package reactor.core.publisher;

import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.function.Supplier;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.Exceptions;
import reactor.core.Fuseable;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Scheduler.Worker;

/**
 * Emits events on a different thread specified by a scheduler callback.
 *
 * @param <T> the value type
 *
 * @see <a href="https://github.com/reactor/reactive-streams-commons">Reactive-Streams-Commons</a>
 */
final class FluxPublishOn<T> extends InternalFluxOperator<T, T> implements Fuseable {

	final Scheduler scheduler;

	final boolean delayError;

	final Supplier<? extends Queue<T>> queueSupplier;

	final int prefetch;

	final int lowTide;

	FluxPublishOn(Flux<? extends T> source,
			Scheduler scheduler,
			boolean delayError,
			int prefetch,
			int lowTide,
			Supplier<? extends Queue<T>> queueSupplier) {
		super(source);
		if (prefetch <= 0) {
			throw new IllegalArgumentException("prefetch > 0 required but it was " + prefetch);
		}
		this.scheduler = Objects.requireNonNull(scheduler, "scheduler");
		this.delayError = delayError;
		this.prefetch = prefetch;
		this.lowTide = lowTide;
		this.queueSupplier = Objects.requireNonNull(queueSupplier, "queueSupplier");
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.RUN_ON) return scheduler;
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.ASYNC;

		return super.scanUnsafe(key);
	}

	@Override
	public int getPrefetch() {
		return prefetch;
	}

	@Override
	@SuppressWarnings("unchecked")
	public @Nullable CoreSubscriber<? super T> subscribeOrReturn(CoreSubscriber<? super T> actual) {
		Worker worker = Objects.requireNonNull(scheduler.createWorker(),
				"The scheduler returned a null worker");

		if (actual instanceof ConditionalSubscriber) {
			ConditionalSubscriber<? super T> cs = (ConditionalSubscriber<? super T>) actual;
			source.subscribe(new PublishOnConditionalSubscriber<>(cs,
					scheduler,
					worker,
					delayError,
					prefetch,
					lowTide,
					queueSupplier));
			return null;
		}
		return new PublishOnSubscriber<>(actual,
				scheduler,
				worker,
				delayError,
				prefetch,
				lowTide,
				queueSupplier);
	}

	static final class PublishOnSubscriber<T>
			implements QueueSubscription<T>, Runnable, InnerOperator<T, T> {

		final CoreSubscriber<? super T> actual;

		final Scheduler scheduler;

		final Worker worker;

		final boolean delayError;

		final int prefetch;

		final int limit;

		final Supplier<? extends Queue<T>> queueSupplier;

		@SuppressWarnings("NotNullFieldNotInitialized") // s initialized in onSubscribe
		Subscription s;

		@SuppressWarnings("NotNullFieldNotInitialized") // initialized in onSubscribe
		Queue<T> queue;

		volatile boolean cancelled;

		volatile boolean done;

		@Nullable Throwable error;

		volatile int wip;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<PublishOnSubscriber> WIP =
				AtomicIntegerFieldUpdater.newUpdater(PublishOnSubscriber.class, "wip");

		volatile int discardGuard;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<PublishOnSubscriber> DISCARD_GUARD =
				AtomicIntegerFieldUpdater.newUpdater(PublishOnSubscriber.class, "discardGuard");

		static final int DRAIN_IDLE = 0;
		static final int DRAIN_SCHEDULED = 1;
		static final int DRAIN_RUNNING = 2;
		static final int DRAIN_DISCARDED = 3;

		volatile int drainGuard;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<PublishOnSubscriber> DRAIN_GUARD =
				AtomicIntegerFieldUpdater.newUpdater(PublishOnSubscriber.class, "drainGuard");

		volatile long requested;
		@SuppressWarnings("rawtypes")
		static final AtomicLongFieldUpdater<PublishOnSubscriber> REQUESTED =
				AtomicLongFieldUpdater.newUpdater(PublishOnSubscriber.class, "requested");

		int sourceMode;

		long produced;

		boolean outputFused;

		PublishOnSubscriber(CoreSubscriber<? super T> actual,
				Scheduler scheduler,
				Worker worker,
				boolean delayError,
				int prefetch,
				int lowTide,
				Supplier<? extends Queue<T>> queueSupplier) {
			this.actual = actual;
			this.worker = worker;
			this.scheduler = scheduler;
			this.delayError = delayError;
			this.prefetch = prefetch;
			this.queueSupplier = queueSupplier;
			this.limit = Operators.unboundedOrLimit(prefetch, lowTide);
		}

		@Override
		public void onSubscribe(Subscription s) {
			if (Operators.validate(this.s, s)) {
				this.s = s;

				if (s instanceof QueueSubscription) {
					@SuppressWarnings("unchecked") QueueSubscription<T> f =
							(QueueSubscription<T>) s;

					int m = f.requestFusion(Fuseable.ANY | Fuseable.THREAD_BARRIER);

					if (m == Fuseable.SYNC) {
						sourceMode = Fuseable.SYNC;
						queue = f;
						done = true;

						actual.onSubscribe(this);
						return;
					}
					if (m == Fuseable.ASYNC) {
						sourceMode = Fuseable.ASYNC;
						queue = f;

						actual.onSubscribe(this);

						s.request(Operators.unboundedOrPrefetch(prefetch));

						return;
					}
				}

				queue = queueSupplier.get();

				actual.onSubscribe(this);

				s.request(Operators.unboundedOrPrefetch(prefetch));
			}
		}

		@Override
		public void onNext(T t) {
			if (sourceMode == ASYNC) {
				trySchedule(this, null, null /* t always null */);
				return;
			}

			if (done) {
				Operators.onNextDropped(t, actual.currentContext());
				return;
			}

			if (cancelled) {
				Operators.onDiscard(t, actual.currentContext());
				return;
			}

			if (!queue.offer(t)) {
				Operators.onDiscard(t, actual.currentContext());
				error = Operators.onOperatorError(s,
						Exceptions.failWithOverflow(Exceptions.BACKPRESSURE_ERROR_QUEUE_FULL),
						t, actual.currentContext());
				done = true;
			}
			trySchedule(this, null, t);
		}

		@Override
		public void onError(Throwable t) {
			if (done) {
				Operators.onErrorDropped(t, actual.currentContext());
				return;
			}
			error = t;
			done = true;
			trySchedule(null, t, null);
		}

		@Override
		public void onComplete() {
			if (done) {
				return;
			}
			done = true;
			//WIP also guards, no competing onNext
			trySchedule(null, null, null);
		}

		@Override
		public void request(long n) {
			if (Operators.validate(n)) {
				Operators.addCap(REQUESTED, this, n);
				//WIP also guards during request and onError is possible
				trySchedule(this, null, null);
			}
		}

		@Override
		public void cancel() {
			if (cancelled) {
				return;
			}

			cancelled = true;
			s.cancel();
			worker.dispose();

			if (WIP.getAndIncrement(this) == 0) {
				// no drain is scheduled or running, so nobody else will discard the queue
				DRAIN_GUARD.lazySet(this, DRAIN_DISCARDED);
				discardQueueOnCancel();
				return;
			}

			// WIP is non-zero both while a drain is running and while a drain task is
			// merely scheduled (not yet started). Disposing the worker above cancels a
			// scheduled-but-not-started task, so such a drain will never run and would
			// never discard the queue. Seize discard ownership from it via drainGuard;
			// a drain that did start (DRAIN_RUNNING) sees cancelled and discards itself.
			if (DRAIN_GUARD.compareAndSet(this, DRAIN_SCHEDULED, DRAIN_DISCARDED) ||
					DRAIN_GUARD.compareAndSet(this, DRAIN_IDLE, DRAIN_DISCARDED)) {
				discardQueueOnCancel();
			}
		}

		void discardQueueOnCancel() {
			if (actual.currentContext() == null) {
				// cancel raced onSubscribe (downstream not yet wired with a context):
				// fall back to a plain clear, discarding itself is impossible without context
				queue.clear();
				return;
			}
			if (sourceMode == ASYNC) {
				// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
				queue.clear();
			}
			else if (outputFused) {
				// We are the holder of the queue, but we still have to perform discarding under the guarded block
				// to prevent any racing done by downstream. The drain never started (ownership seized
				// above), so there is no racing drain loop consuming from the queue.
				this.clear();
			}
			else {
				// discard MUST be happening only and only if there is no racing on elements consumption,
				// which is guaranteed by drainGuard ownership here in case non-fused output
				Operators.onDiscardQueueWithClear(queue, actual.currentContext(), null);
			}
		}

		/**
		 * Re-acquires drain ownership ({@code DRAIN_RUNNING}) after yielding it at the
		 * missed-count exit gate, so a racing {@code cancel()} or a freshly scheduled
		 * drain task cannot both poll the queue concurrently.
		 *
		 * @return false if cancel seized discard ownership in the meantime (DRAIN_DISCARDED),
		 *         in which case the caller must stop polling the queue immediately
		 */
		boolean acquireRunning() {
			for (;;) {
				int dg = drainGuard;
				if (dg == DRAIN_RUNNING) {
					return true;
				}
				if (dg == DRAIN_DISCARDED) {
					return false;
				}
				if (DRAIN_GUARD.compareAndSet(this, dg, DRAIN_RUNNING)) {
					return true;
				}
			}
		}

		void trySchedule(
				@Nullable Subscription subscription,
				@Nullable Throwable suppressed,
				@Nullable Object dataSignal) {
			if (WIP.getAndIncrement(this) != 0) {
				if (cancelled) {
					if (sourceMode == ASYNC) {
						// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
						queue.clear();
					}
					else {
						// discard given dataSignal since no more is enqueued (spec guarantees serialised onXXX calls)
						Operators.onDiscard(dataSignal, actual.currentContext());
					}
				}
				return;
			}

			// claim the drain slot before releasing the task to the worker: a cancel that
			// arrives while the task is merely scheduled must be able to seize discard
			// ownership (see cancel()), since disposing the worker cancels the task.
			for (;;) {
				int dg = drainGuard;
				if (dg == DRAIN_DISCARDED) {
					// cancel already seized discard ownership and swept the queue at seizure
					// time; discard the signalling element if it was enqueued after that sweep
					if (sourceMode == ASYNC) {
						queue.clear();
					}
					else {
						Operators.onDiscard(dataSignal, actual.currentContext());
					}
					return;
				}
				if (dg == DRAIN_IDLE) {
					if (DRAIN_GUARD.compareAndSet(this, dg, DRAIN_SCHEDULED)) {
						break;
					}
					continue;
				}
				if (dg == DRAIN_SCHEDULED) {
					// a drain task is already pending and will observe our WIP increment
					return;
				}
				// DRAIN_RUNNING with WIP == 0 means the running drain is exiting (it yields
				// ownership before subtracting WIP); spin until it releases the slot
				Thread.yield();
			}

			try {
				worker.schedule(this);
			}
			catch (RejectedExecutionException ree) {
				// the drain task will never run, so the queue keeps no owner: seize discard
				// ownership so a racing cancel does not discard a second time (queue already
				// swept below), and a later trySchedule/cancel respects the terminal state
				DRAIN_GUARD.lazySet(this, DRAIN_DISCARDED);
				if (cancelled) {
					// cancel already seized discard ownership and swept the queue; the
					// WIP==0 branch below would discard a second time, so just drop the error
					Operators.onErrorDropped(ree, actual.currentContext());
					return;
				}
				if (sourceMode == ASYNC) {
					// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
					queue.clear();
				} else if (outputFused) {
					// We are the holder of the queue, but we still have to perform discarding under the guarded block
					// to prevent any racing done by downstream
					this.clear();
				}
				else {
					// In all other modes we are free to discard queue immediately since there is no racing on pooling
					Operators.onDiscardQueueWithClear(queue, actual.currentContext(), null);
				}

				if (cancelled) {
					Operators.onErrorDropped(ree, actual.currentContext());
					return;
				}

				actual.onError(Operators.onRejectedExecution(ree, subscription, suppressed, dataSignal,
						actual.currentContext()));
			}
		}

		void runSync() {
			int missed = 1;

			final Subscriber<? super T> a = actual;
			final Queue<T> q = queue;

			long e = produced;

			for (; ; ) {

				long r = requested;

				while (e != r) {
					T v;

					try {
						v = q.poll();
					}
					catch (Throwable ex) {
						doError(a, Operators.onOperatorError(s, ex,
								actual.currentContext()));
						return;
					}

					if (cancelled) {
						Operators.onDiscard(v, actual.currentContext());
						Operators.onDiscardQueueWithClear(q, actual.currentContext(), null);
						return;
					}
					if (v == null) {
						doComplete(a);
						return;
					}

					a.onNext(v);

					e++;
				}

				if (cancelled) {
					Operators.onDiscardQueueWithClear(q, actual.currentContext(), null);
					return;
				}

				if (q.isEmpty()) {
					doComplete(a);
					return;
				}

				int w = wip;
				if (missed == w) {
					produced = e;
					// yield drain ownership before releasing WIP so cancel can seize discard
					// if this loop exit races it (queue may hold elements awaiting demand)
					DRAIN_GUARD.compareAndSet(this, DRAIN_RUNNING, DRAIN_IDLE);
					missed = WIP.addAndGet(this, -missed);
					if (missed == 0) {
						break;
					}
					if (!acquireRunning()) {
						// cancel seized discard ownership; stop polling the queue
						return;
					}
				}
				else {
					missed = w;
				}
			}
		}

		void runAsync() {
			int missed = 1;

			final Subscriber<? super T> a = actual;
			final Queue<T> q = queue;

			long e = produced;

			for (; ; ) {

				long r = requested;

				while (e != r) {
					boolean d = done;
					T v;

					try {
						v = q.poll();
					}
					catch (Throwable ex) {
						Exceptions.throwIfFatal(ex);
						s.cancel();
						if (sourceMode == ASYNC) {
							// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
							queue.clear();
						} else {
							// discard MUST be happening only and only if there is no racing on elements consumption
							// which is guaranteed by the WIP guard here
							Operators.onDiscardQueueWithClear(queue, actual.currentContext(), null);
						}

						doError(a, Operators.onOperatorError(ex, actual.currentContext()));
						return;
					}

					boolean empty = v == null;

					if (checkTerminated(d, empty, a, v)) {
						return;
					}

					if (empty) {
						break;
					}

					a.onNext(v);

					e++;
					if (e == limit) {
						if (r != Long.MAX_VALUE) {
							r = REQUESTED.addAndGet(this, -e);
						}
						s.request(e);
						e = 0L;
					}
				}

				if (e == r && checkTerminated(done, q.isEmpty(), a, null)) {
					return;
				}

				int w = wip;
				if (missed == w) {
					produced = e;
					// yield drain ownership before releasing WIP so cancel can seize discard
					// if this loop exit races it (queue may hold elements awaiting demand)
					DRAIN_GUARD.compareAndSet(this, DRAIN_RUNNING, DRAIN_IDLE);
					missed = WIP.addAndGet(this, -missed);
					if (missed == 0) {
						break;
					}
					if (!acquireRunning()) {
						// cancel seized discard ownership; stop polling the queue
						return;
					}
				}
				else {
					missed = w;
				}
			}
		}

		@SuppressWarnings("DataFlowIssue") // fusion passes nulls via onNext
		void runBackfused() {
			int missed = 1;

			for (; ; ) {

				if (cancelled) {
					// We are the holder of the queue, but we still have to perform discarding under the guarded block
					// to prevent any racing done by downstream
					this.clear();
					return;
				}

				boolean d = done;

				actual.onNext(null);

				if (d) {
					Throwable e = error;
					if (e != null) {
						doError(actual, e);
					}
					else {
						doComplete(actual);
					}
					return;
				}

				if (missed == wip) {
					// yield drain ownership before releasing WIP (see runSync)
					DRAIN_GUARD.compareAndSet(this, DRAIN_RUNNING, DRAIN_IDLE);
					missed = WIP.addAndGet(this, -missed);
					if (missed == 0) {
						break;
					}
					if (!acquireRunning()) {
						// cancel seized discard ownership; stop polling the queue
						return;
					}
				}
				else {
					missed = WIP.addAndGet(this, -missed);
				}
			}
		}

		void doComplete(Subscriber<?> a) {
			a.onComplete();
			worker.dispose();
		}

		void doError(Subscriber<?> a, Throwable e) {
			try {
				a.onError(e);
			}
			finally {
				worker.dispose();
			}
		}

		@Override
		public void run() {
			// claim drain ownership; bow out if cancel seized discard (DRAIN_DISCARDED, the
			// scheduled task was cancelled by worker.dispose()) or another drain invocation
			// already owns draining via the missed-count handoff (DRAIN_RUNNING)
			for (;;) {
				int dg = drainGuard;
				if (dg == DRAIN_SCHEDULED) {
					if (DRAIN_GUARD.compareAndSet(this, dg, DRAIN_RUNNING)) {
						break;
					}
					continue;
				}
				return;
			}

			if (outputFused) {
				runBackfused();
			}
			else if (sourceMode == Fuseable.SYNC) {
				runSync();
			}
			else {
				runAsync();
			}
		}

		boolean checkTerminated(boolean d, boolean empty, Subscriber<?> a, @Nullable T v) {
			if (cancelled) {
				Operators.onDiscard(v, actual.currentContext());
				if (sourceMode == ASYNC) {
					// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
					queue.clear();
				} else {
					// discard MUST be happening only and only if there is no racing on elements consumption
					// which is guaranteed by the WIP guard here
					Operators.onDiscardQueueWithClear(queue, actual.currentContext(), null);
				}
				return true;
			}
			if (d) {
				if (delayError) {
					if (empty) {
						Throwable e = error;
						if (e != null) {
							doError(a, e);
						}
						else {
							doComplete(a);
						}
						return true;
					}
				}
				else {
					Throwable e = error;
					if (e != null) {
						Operators.onDiscard(v, actual.currentContext());
						if (sourceMode == ASYNC) {
							// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
							queue.clear();
						} else {
							// discard MUST be happening only and only if there is no racing on elements consumption
							// which is guaranteed by the WIP guard here
							Operators.onDiscardQueueWithClear(queue, actual.currentContext(), null);
						}
						doError(a, e);
						return true;
					}
					else if (empty) {
						doComplete(a);
						return true;
					}
				}
			}

			return false;
		}

		@Override
		public @Nullable Object scanUnsafe(Attr key) {
			if (key == Attr.REQUESTED_FROM_DOWNSTREAM ) return requested;
			if (key == Attr.PARENT ) return s;
			if (key == Attr.CANCELLED) return cancelled;
			if (key == Attr.TERMINATED) return done;
			if (key == Attr.BUFFERED) return queue != null ? queue.size() : 0;
			if (key == Attr.ERROR) return error;
			if (key == Attr.DELAY_ERROR) return delayError;
			if (key == Attr.PREFETCH) return prefetch;
			if (key == Attr.RUN_ON) return worker;
			if (key == Attr.RUN_STYLE) return Attr.RunStyle.ASYNC;

			return InnerOperator.super.scanUnsafe(key);
		}

		@Override
		public CoreSubscriber<? super T> actual() {
			return actual;
		}

		@Override
		public void clear() {
			// use guard on the queue instance as the best way to ensure there is no racing on draining
			// the call to this method must be done only during the ASYNC fusion so all the callers will be waiting
			// this should not be performance costly with the assumption the cancel is rare operation
			if (DISCARD_GUARD.getAndIncrement(this) != 0) {
				return;
			}

			int missed = 1;

			for (;;) {
				Operators.onDiscardQueueWithClear(queue, actual.currentContext(), null);

				int dg = discardGuard;
				if (missed == dg) {
					missed = DISCARD_GUARD.addAndGet(this, -missed);
					if (missed == 0) {
						break;
					}
				}
				else {
					missed = dg;
				}
			}
		}

		@Override
		public boolean isEmpty() {
			return queue.isEmpty();
		}

		@Override
		public @Nullable T poll() {
			T v = queue.poll();
			if (v != null && sourceMode != SYNC) {
				long p = produced + 1;
				if (p == limit) {
					produced = 0;
					s.request(p);
				}
				else {
					produced = p;
				}
			}
			return v;
		}

		@Override
		public int requestFusion(int requestedMode) {
			if ((requestedMode & ASYNC) != 0) {
				outputFused = true;
				return ASYNC;
			}
			return NONE;
		}

		@Override
		public int size() {
			return queue.size();
		}
	}

	static final class PublishOnConditionalSubscriber<T>
			implements QueueSubscription<T>, Runnable, InnerOperator<T, T> {

		final ConditionalSubscriber<? super T> actual;

		final Worker worker;

		final Scheduler scheduler;

		final boolean delayError;

		final int prefetch;

		final int limit;

		final Supplier<? extends Queue<T>> queueSupplier;

		@SuppressWarnings("NotNullFieldNotInitialized") // s initialized in onSubscribe
		Subscription s;

		@SuppressWarnings("NotNullFieldNotInitialized") // initialized in onSubscribe
		Queue<T> queue;

		volatile boolean cancelled;

		volatile boolean done;

		@Nullable Throwable error;

		volatile int wip;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<PublishOnConditionalSubscriber> WIP =
				AtomicIntegerFieldUpdater.newUpdater(PublishOnConditionalSubscriber.class,
						"wip");

		volatile int discardGuard;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<PublishOnConditionalSubscriber> DISCARD_GUARD =
				AtomicIntegerFieldUpdater.newUpdater(PublishOnConditionalSubscriber.class,
						"discardGuard");

		static final int DRAIN_IDLE = 0;
		static final int DRAIN_SCHEDULED = 1;
		static final int DRAIN_RUNNING = 2;
		static final int DRAIN_DISCARDED = 3;

		volatile int drainGuard;
		@SuppressWarnings("rawtypes")
		static final AtomicIntegerFieldUpdater<PublishOnConditionalSubscriber> DRAIN_GUARD =
				AtomicIntegerFieldUpdater.newUpdater(PublishOnConditionalSubscriber.class,
						"drainGuard");

		volatile long requested;
		@SuppressWarnings("rawtypes")
		static final AtomicLongFieldUpdater<PublishOnConditionalSubscriber> REQUESTED =
				AtomicLongFieldUpdater.newUpdater(PublishOnConditionalSubscriber.class,
						"requested");

		int sourceMode;

		long produced;

		long consumed;

		boolean outputFused;

		PublishOnConditionalSubscriber(ConditionalSubscriber<? super T> actual,
				Scheduler scheduler,
				Worker worker,
				boolean delayError,
				int prefetch,
				int lowTide,
				Supplier<? extends Queue<T>> queueSupplier) {
			this.actual = actual;
			this.worker = worker;
			this.scheduler = scheduler;
			this.delayError = delayError;
			this.prefetch = prefetch;
			this.queueSupplier = queueSupplier;
			this.limit = Operators.unboundedOrLimit(prefetch, lowTide);
		}

		@Override
		public void onSubscribe(Subscription s) {
			if (Operators.validate(this.s, s)) {
				this.s = s;

				if (s instanceof QueueSubscription) {
					@SuppressWarnings("unchecked") QueueSubscription<T> f =
							(QueueSubscription<T>) s;

					int m = f.requestFusion(Fuseable.ANY | Fuseable.THREAD_BARRIER);

					if (m == Fuseable.SYNC) {
						sourceMode = Fuseable.SYNC;
						queue = f;
						done = true;

						actual.onSubscribe(this);
						return;
					}
					if (m == Fuseable.ASYNC) {
						sourceMode = Fuseable.ASYNC;
						queue = f;

						actual.onSubscribe(this);

						s.request(Operators.unboundedOrPrefetch(prefetch));

						return;
					}
				}

				queue = queueSupplier.get();

				actual.onSubscribe(this);

				s.request(Operators.unboundedOrPrefetch(prefetch));
			}
		}

		@Override
		public void onNext(T t) {
			if (sourceMode == ASYNC) {
				trySchedule(this, null, null /* t always null */);
				return;
			}

			if (done) {
				Operators.onNextDropped(t, actual.currentContext());
				return;
			}

			if (cancelled) {
				Operators.onDiscard(t, actual.currentContext());
				return;
			}

			if (!queue.offer(t)) {
				Operators.onDiscard(t, actual.currentContext());
				error = Operators.onOperatorError(s, Exceptions.failWithOverflow(Exceptions.BACKPRESSURE_ERROR_QUEUE_FULL), t,
						actual.currentContext());
				done = true;
			}
			trySchedule(this, null, t);
		}

		@Override
		public void onError(Throwable t) {
			if (done) {
				Operators.onErrorDropped(t, actual.currentContext());
				return;
			}
			error = t;
			done = true;
			trySchedule(null, t, null);
		}

		@Override
		public void onComplete() {
			if (done) {
				return;
			}
			done = true;
			trySchedule(null, null, null);
		}

		@Override
		public void request(long n) {
			if (Operators.validate(n)) {
				Operators.addCap(REQUESTED, this, n);
				trySchedule(this, null, null);
			}
		}

		@Override
		public void cancel() {
			if (cancelled) {
				return;
			}

			cancelled = true;
			s.cancel();
			worker.dispose();

			if (WIP.getAndIncrement(this) == 0) {
				// no drain is scheduled or running, so nobody else will discard the queue
				DRAIN_GUARD.lazySet(this, DRAIN_DISCARDED);
				discardQueueOnCancel();
				return;
			}

			// WIP is non-zero both while a drain is running and while a drain task is
			// merely scheduled (not yet started). Disposing the worker above cancels a
			// scheduled-but-not-started task, so such a drain will never run and would
			// never discard the queue. Seize discard ownership from it via drainGuard;
			// a drain that did start (DRAIN_RUNNING) sees cancelled and discards itself.
			if (DRAIN_GUARD.compareAndSet(this, DRAIN_SCHEDULED, DRAIN_DISCARDED) ||
					DRAIN_GUARD.compareAndSet(this, DRAIN_IDLE, DRAIN_DISCARDED)) {
				discardQueueOnCancel();
			}
		}

		void discardQueueOnCancel() {
			if (actual.currentContext() == null) {
				// cancel raced onSubscribe (downstream not yet wired with a context):
				// fall back to a plain clear, discarding itself is impossible without context
				queue.clear();
				return;
			}
			if (sourceMode == ASYNC) {
				// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
				queue.clear();
			}
			else if (outputFused) {
				// We are the holder of the queue, but we still have to perform discarding under the guarded block
				// to prevent any racing done by downstream. The drain never started (ownership seized
				// above), so there is no racing drain loop consuming from the queue.
				this.clear();
			}
			else {
				// discard MUST be happening only and only if there is no racing on elements consumption,
				// which is guaranteed by drainGuard ownership here in case non-fused output
				Operators.onDiscardQueueWithClear(queue, actual.currentContext(), null);
			}
		}

		/**
		 * Re-acquires drain ownership ({@code DRAIN_RUNNING}) after yielding it at the
		 * missed-count exit gate, so a racing {@code cancel()} or a freshly scheduled
		 * drain task cannot both poll the queue concurrently.
		 *
		 * @return false if cancel seized discard ownership in the meantime (DRAIN_DISCARDED),
		 *         in which case the caller must stop polling the queue immediately
		 */
		boolean acquireRunning() {
			for (;;) {
				int dg = drainGuard;
				if (dg == DRAIN_RUNNING) {
					return true;
				}
				if (dg == DRAIN_DISCARDED) {
					return false;
				}
				if (DRAIN_GUARD.compareAndSet(this, dg, DRAIN_RUNNING)) {
					return true;
				}
			}
		}

		void trySchedule(
				@Nullable Subscription subscription,
				@Nullable Throwable suppressed,
				@Nullable Object dataSignal) {
			if (WIP.getAndIncrement(this) != 0) {
				if (cancelled) {
					if (sourceMode == ASYNC) {
						// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
						queue.clear();
					}
					else {
						// discard given dataSignal since no more is enqueued (spec guarantees serialised onXXX calls)
						Operators.onDiscard(dataSignal, actual.currentContext());
					}
				}
				return;
			}

			// claim the drain slot before releasing the task to the worker: a cancel that
			// arrives while the task is merely scheduled must be able to seize discard
			// ownership (see cancel()), since disposing the worker cancels the task.
			for (;;) {
				int dg = drainGuard;
				if (dg == DRAIN_DISCARDED) {
					// cancel already seized discard ownership and swept the queue at seizure
					// time; discard the signalling element if it was enqueued after that sweep
					if (sourceMode == ASYNC) {
						queue.clear();
					}
					else {
						Operators.onDiscard(dataSignal, actual.currentContext());
					}
					return;
				}
				if (dg == DRAIN_IDLE) {
					if (DRAIN_GUARD.compareAndSet(this, dg, DRAIN_SCHEDULED)) {
						break;
					}
					continue;
				}
				if (dg == DRAIN_SCHEDULED) {
					// a drain task is already pending and will observe our WIP increment
					return;
				}
				// DRAIN_RUNNING with WIP == 0 means the running drain is exiting (it yields
				// ownership before subtracting WIP); spin until it releases the slot
				Thread.yield();
			}

			try {
				worker.schedule(this);
			}
			catch (RejectedExecutionException ree) {
				// the drain task will never run, so the queue keeps no owner: seize discard
				// ownership so a racing cancel does not discard a second time (queue already
				// swept below), and a later trySchedule/cancel respects the terminal state
				DRAIN_GUARD.lazySet(this, DRAIN_DISCARDED);
				if (cancelled) {
					// cancel already seized discard ownership and swept the queue; the
					// WIP==0 branch below would discard a second time, so just drop the error
					Operators.onErrorDropped(ree, actual.currentContext());
					return;
				}
				if (sourceMode == ASYNC) {
					// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
					queue.clear();
				} else if (outputFused) {
					// We are the holder of the queue, but we still have to perform discarding under the guarded block
					// to prevent any racing done by downstream
					this.clear();
				}
				else {
					// In all other modes we are free to discard queue immediately since there is no racing on pooling
					Operators.onDiscardQueueWithClear(queue, actual.currentContext(), null);
				}

				if (cancelled) {
					Operators.onErrorDropped(ree, actual.currentContext());
					return;
				}

				actual.onError(Operators.onRejectedExecution(ree, subscription, suppressed, dataSignal,
						actual.currentContext()));
			}
		}

		void runSync() {
			int missed = 1;

			final ConditionalSubscriber<? super T> a = actual;
			final Queue<T> q = queue;

			long e = produced;

			for (; ; ) {

				long r = requested;

				while (e != r) {
					T v;
					try {
						v = q.poll();
					}
					catch (Throwable ex) {
						doError(a, Operators.onOperatorError(s, ex,
								actual.currentContext()));
						return;
					}

					if (cancelled) {
						Operators.onDiscard(v, actual.currentContext());
						Operators.onDiscardQueueWithClear(q, actual.currentContext(), null);
						return;
					}
					if (v == null) {
						doComplete(a);
						return;
					}

					if (a.tryOnNext(v)) {
						e++;
					}
				}

				if (cancelled) {
					Operators.onDiscardQueueWithClear(q, actual.currentContext(), null);
					return;
				}

				if (q.isEmpty()) {
					doComplete(a);
					return;
				}

				int w = wip;
				if (missed == w) {
					produced = e;
					// yield drain ownership before releasing WIP so cancel can seize discard
					// if this loop exit races it (queue may hold elements awaiting demand)
					DRAIN_GUARD.compareAndSet(this, DRAIN_RUNNING, DRAIN_IDLE);
					missed = WIP.addAndGet(this, -missed);
					if (missed == 0) {
						break;
					}
					if (!acquireRunning()) {
						// cancel seized discard ownership; stop polling the queue
						return;
					}
				}
				else {
					missed = w;
				}
			}
		}

		void runAsync() {
			int missed = 1;

			final ConditionalSubscriber<? super T> a = actual;
			final Queue<T> q = queue;

			long emitted = produced;
			long polled = consumed;

			for (; ; ) {

				long r = requested;

				while (emitted != r) {
					boolean d = done;
					T v;
					try {
						v = q.poll();
					}
					catch (Throwable ex) {
						Exceptions.throwIfFatal(ex);
						s.cancel();
						// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
						q.clear();

						doError(a, Operators.onOperatorError(ex, actual.currentContext()));
						return;
					}
					boolean empty = v == null;

					if (checkTerminated(d, empty, a, v)) {
						return;
					}

					if (empty) {
						break;
					}

					if (a.tryOnNext(v)) {
						emitted++;
					}

					polled++;

					if (polled == limit) {
						s.request(polled);
						polled = 0L;
					}
				}

				if (emitted == r && checkTerminated(done, q.isEmpty(), a, null)) {
					return;
				}

				int w = wip;
				if (missed == w) {
					produced = emitted;
					consumed = polled;
					// yield drain ownership before releasing WIP so cancel can seize discard
					// if this loop exit races it (queue may hold elements awaiting demand)
					DRAIN_GUARD.compareAndSet(this, DRAIN_RUNNING, DRAIN_IDLE);
					missed = WIP.addAndGet(this, -missed);
					if (missed == 0) {
						break;
					}
					if (!acquireRunning()) {
						// cancel seized discard ownership; stop polling the queue
						return;
					}
				}
				else {
					missed = w;
				}
			}

		}

		@SuppressWarnings("DataFlowIssue") // fusion passes nulls via onNext
		void runBackfused() {
			int missed = 1;

			for (; ; ) {

				if (cancelled) {
					// We are the holder of the queue, but we still have to perform discarding under the guarded block
					// to prevent any racing done by downstream
					this.clear();
					return;
				}

				boolean d = done;

				actual.onNext(null);

				if (d) {
					Throwable e = error;
					if (e != null) {
						doError(actual, e);
					}
					else {
						doComplete(actual);
					}
					return;
				}

				if (missed == wip) {
					// yield drain ownership before releasing WIP (see runSync)
					DRAIN_GUARD.compareAndSet(this, DRAIN_RUNNING, DRAIN_IDLE);
					missed = WIP.addAndGet(this, -missed);
					if (missed == 0) {
						break;
					}
					if (!acquireRunning()) {
						// cancel seized discard ownership; stop polling the queue
						return;
					}
				}
				else {
					missed = WIP.addAndGet(this, -missed);
				}
			}
		}

		@Override
		public void run() {
			// claim drain ownership; bow out if cancel seized discard (DRAIN_DISCARDED, the
			// scheduled task was cancelled by worker.dispose()) or another drain invocation
			// already owns draining via the missed-count handoff (DRAIN_RUNNING)
			for (;;) {
				int dg = drainGuard;
				if (dg == DRAIN_SCHEDULED) {
					if (DRAIN_GUARD.compareAndSet(this, dg, DRAIN_RUNNING)) {
						break;
					}
					continue;
				}
				return;
			}

			if (outputFused) {
				runBackfused();
			}
			else if (sourceMode == Fuseable.SYNC) {
				runSync();
			}
			else {
				runAsync();
			}
		}

		@Override
		public CoreSubscriber<? super T> actual() {
			return actual;
		}

		@Override
		public @Nullable Object scanUnsafe(Attr key) {
			if (key == Attr.REQUESTED_FROM_DOWNSTREAM) return requested;
			if (key == Attr.PARENT) return s;
			if (key == Attr.CANCELLED) return cancelled;
			if (key == Attr.TERMINATED) return done;
			if (key == Attr.BUFFERED) return queue != null ? queue.size() : 0;
			if (key == Attr.ERROR) return error;
			if (key == Attr.DELAY_ERROR) return delayError;
			if (key == Attr.PREFETCH) return prefetch;
			if (key == Attr.RUN_ON) return worker;
			if (key == Attr.RUN_STYLE) return Attr.RunStyle.ASYNC;

			return InnerOperator.super.scanUnsafe(key);
		}

		void doComplete(Subscriber<?> a) {
			a.onComplete();
			worker.dispose();
		}

		void doError(Subscriber<?> a, Throwable e) {
			try {
				a.onError(e);
			}
			finally {
				worker.dispose();
			}
		}

		boolean checkTerminated(boolean d, boolean empty, Subscriber<?> a, @Nullable T v) {
			if (cancelled) {
				Operators.onDiscard(v, actual.currentContext());
				if (sourceMode == ASYNC) {
					// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
					queue.clear();
				} else {
					// discard MUST be happening only and only if there is no racing on elements consumption
					// which is guaranteed by the WIP guard here
					Operators.onDiscardQueueWithClear(queue, actual.currentContext(), null);
				}
				return true;
			}
			if (d) {
				if (delayError) {
					if (empty) {
						Throwable e = error;
						if (e != null) {
							doError(a, e);
						}
						else {
							doComplete(a);
						}
						return true;
					}
				}
				else {
					Throwable e = error;
					if (e != null) {
						Operators.onDiscard(v, actual.currentContext());
						if (sourceMode == ASYNC) {
							// delegates discarding to the queue holder to ensure there is no racing on draining from the SpScQueue
							queue.clear();
						} else {
							// discard MUST be happening only and only if there is no racing on elements consumption
							// which is guaranteed by the WIP guard here
							Operators.onDiscardQueueWithClear(queue, actual.currentContext(), null);
						}
						doError(a, e);
						return true;
					}
					else if (empty) {
						doComplete(a);
						return true;
					}
				}
			}

			return false;
		}

		@Override
		public void clear() {
			// use guard on the queue instance as the best way to ensure there is no racing on draining
			// the call to this method must be done only during the ASYNC fusion so all the callers will be waiting
			// this should not be performance costly with the assumption the cancel is rare operation
			if (DISCARD_GUARD.getAndIncrement(this) != 0) {
				return;
			}

			int missed = 1;

			for (;;) {
				Operators.onDiscardQueueWithClear(queue, actual.currentContext(), null);

				int dg = discardGuard;
				if (missed == dg) {
					missed = DISCARD_GUARD.addAndGet(this, -missed);
					if (missed == 0) {
						break;
					}
				}
				else {
					missed = dg;
				}
			}
		}

		@Override
		public boolean isEmpty() {
			return queue.isEmpty();
		}

		@Override
		public @Nullable T poll() {
			T v = queue.poll();
			if (v != null && sourceMode != SYNC) {
				long p = consumed + 1;
				if (p == limit) {
					consumed = 0;
					s.request(p);
				}
				else {
					consumed = p;
				}
			}
			return v;
		}

		@Override
		public int requestFusion(int requestedMode) {
			if ((requestedMode & ASYNC) != 0) {
				outputFused = true;
				return ASYNC;
			}
			return NONE;
		}

		@Override
		public int size() {
			return queue.size();
		}
	}
}

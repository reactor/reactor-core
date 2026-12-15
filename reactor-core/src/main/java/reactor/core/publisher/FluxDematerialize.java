/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscription;

import reactor.core.CoreSubscriber;

/**
 * @author Stephane Maldini
 */
final class FluxDematerialize<T> extends InternalFluxOperator<Signal<T>, T> {

	FluxDematerialize(Flux<Signal<T>> source) {
		super(source);
	}

	@Override
	public CoreSubscriber<? super Signal<T>> subscribeOrReturn(CoreSubscriber<? super T> actual) {
		return new DematerializeSubscriber<>(actual, false);
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		return super.scanUnsafe(key);
	}

	static final class DematerializeSubscriber<T> implements InnerOperator<Signal<T>, T> {

		final CoreSubscriber<? super T> actual;
		final boolean                   completeAfterOnNext;

		@SuppressWarnings("NotNullFieldNotInitialized") // s
		Subscription s;

		boolean done;

		volatile boolean cancelled;

		DematerializeSubscriber(CoreSubscriber<? super T> subscriber, boolean completeAfterOnNext) {
			this.actual = subscriber;
			this.completeAfterOnNext = completeAfterOnNext;
		}

		@Override
		public @Nullable Object scanUnsafe(Attr key) {
			if (key == Attr.PARENT) return s;
			if (key == Attr.TERMINATED) return done;
			if (key == Attr.CANCELLED) return cancelled;
			if (key == Attr.PREFETCH) return 0;
			if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;

			return InnerOperator.super.scanUnsafe(key);
		}

		@Override
		public void onSubscribe(Subscription s) {
			if (Operators.validate(this.s, s)) {
				this.s = s;

				actual.onSubscribe(this);
			}
		}

		@Override
		public void onNext(Signal<T> t) {
			if (done) {
				//TODO interpret the Signal and drop differently?
				Operators.onNextDropped(t, actual.currentContext());
				return;
			}

			if (t.isOnComplete()) {
				s.cancel();
				onComplete();
			}
			else if (t.isOnError()) {
				s.cancel();
				Throwable throwable = t.getThrowable();
				assert throwable != null : "Throwable can't be null when Signal.isOnError() is true";
				onError(throwable);
			}
			else if (t.isOnNext()) {
				T next = t.get();
				assert next != null : "Value can't be null when Signal.isOnNext() is true";
				actual.onNext(next);
				if (completeAfterOnNext) {
					onComplete();
				}
			}
		}

		@Override
		public void onError(Throwable t) {
			if (done) {
				Operators.onErrorDropped(t, actual.currentContext());
				return;
			}
			done = true;
			actual.onError(t);
		}

		@Override
		public void onComplete() {
			if (done) {
				return;
			}
			done = true;
			actual.onComplete();
		}

		@Override
		public void request(long n) {
			if (Operators.validate(n)) {
				s.request(n);
			}
		}

		@Override
		public void cancel() {
			if (!cancelled) {
				cancelled = true;
				s.cancel();
			}
		}

		@Override
		public CoreSubscriber<? super T> actual() {
			return actual;
		}
	}
}

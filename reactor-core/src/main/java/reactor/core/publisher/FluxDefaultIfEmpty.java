/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import org.jspecify.annotations.Nullable;
import reactor.core.CoreSubscriber;

/**
 * Emits a scalar value if the source sequence turns out to be empty.
 *
 * @param <T> the value type
 * @see <a href="https://github.com/reactor/reactive-streams-commons">Reactive-Streams-Commons</a>
 */
final class FluxDefaultIfEmpty<T> extends InternalFluxOperator<T, T> {

	final T value;

	FluxDefaultIfEmpty(Flux<? extends T> source, T value) {
		super(source);
		this.value = Objects.requireNonNull(value, "value");
	}

	@Override
	public CoreSubscriber<? super T> subscribeOrReturn(CoreSubscriber<? super T> actual) {
		return new DefaultIfEmptySubscriber<>(actual, value);
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		return super.scanUnsafe(key);
	}

	static final class DefaultIfEmptySubscriber<T>
			extends Operators.BaseFluxToMonoOperator<T, T> {

		boolean done;

		boolean hasValue;

		volatile @Nullable T fallbackValue;

		@SuppressWarnings("rawtypes")
		static final AtomicReferenceFieldUpdater<DefaultIfEmptySubscriber, @Nullable Object> FALLBACK_VALUE =
				AtomicReferenceFieldUpdater.newUpdater(DefaultIfEmptySubscriber.class, Object.class, "fallbackValue");

		DefaultIfEmptySubscriber(CoreSubscriber<? super T> actual, T fallbackValue) {
			super(actual);
			FALLBACK_VALUE.lazySet(this, fallbackValue);
		}

		@Override
		public @Nullable Object scanUnsafe(Attr key) {
			if (key == Attr.TERMINATED) return done;

			return super.scanUnsafe(key);
		}

		@Override
		public void request(long n) {
			if (!hasRequest) {
				hasRequest = true;

				final int state = this.state;

				if (state != 1 && STATE.compareAndSet(this, state, state | 1)) {
					if (state > 1) {
						final T fallbackValue = this.fallbackValue;
						if (fallbackValue != null && FALLBACK_VALUE.compareAndSet(this,
								fallbackValue,
								null)) {
							// completed before request means source was empty
							actual.onNext(fallbackValue);
							actual.onComplete();
 						}
						return;
					}
				}
			}

			s.request(n);
		}

		@Override
		public void cancel() {
			super.cancel();

			final T fallbackValue = this.fallbackValue;
			if (fallbackValue != null && FALLBACK_VALUE.compareAndSet(this, fallbackValue, null)) {
				Operators.onDiscard(fallbackValue, actual.currentContext());
			}
		}

		@Override
		public void onNext(T t) {
			if (!hasValue) {
				hasValue = true;

				final T fallbackValue = this.fallbackValue;
				if (fallbackValue != null && FALLBACK_VALUE.compareAndSet(this, fallbackValue, null)) {
					Operators.onDiscard(fallbackValue, actual.currentContext());
				}
			}

			actual.onNext(t);
		}

		@Override
		public void onComplete() {
			if (done) {
				return;
			}

			done = true;

			if (!hasValue) {
				completePossiblyEmpty();

				return;
			}

			actual.onComplete();
		}

		@Override
		public void onError(Throwable t) {
			if (done) {
				return;
			}

			done = true;
			if (!hasValue) {
				final T fallbackValue = this.fallbackValue;
				if (fallbackValue != null && FALLBACK_VALUE.compareAndSet(this, fallbackValue, null)) {
					Operators.onDiscard(t, actual.currentContext());
				}
			}

			actual.onError(t);
		}

		@Override
		@Nullable T accumulatedValue() {
			final T fallbackValue = this.fallbackValue;
			if (fallbackValue != null && FALLBACK_VALUE.compareAndSet(this, fallbackValue, null)) {
				return fallbackValue;
			}
			return null;
		}
	}
}

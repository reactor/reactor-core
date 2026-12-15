/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.Objects;
import java.util.function.BiFunction;
import java.util.function.Supplier;

import org.jspecify.annotations.Nullable;
import reactor.core.CoreSubscriber;
import reactor.core.Fuseable;

/**
 * Aggregates the source values with the help of an accumulator
 * function and emits the final accumulated value.
 *
 * @param <T> the source value type
 * @param <R> the accumulated result type
 *
 * @see <a href="https://github.com/reactor/reactive-streams-commons">Reactive-Streams-Commons</a>
 */
final class MonoReduceSeed<T, R> extends MonoFromFluxOperator<T, R>
		implements Fuseable {

	final Supplier<R> initialSupplier;

	final BiFunction<R, ? super T, R> accumulator;

	MonoReduceSeed(Flux<? extends T> source,
			Supplier<R> initialSupplier,
			BiFunction<R, ? super T, R> accumulator) {
		super(source);
		this.initialSupplier = Objects.requireNonNull(initialSupplier, "initialSupplier");
		this.accumulator = Objects.requireNonNull(accumulator, "accumulator");
	}

	@Override
	public CoreSubscriber<? super T> subscribeOrReturn(CoreSubscriber<? super R> actual) {
		R initialValue = Objects.requireNonNull(initialSupplier.get(),
				"The initial value supplied is null");

		return new ReduceSeedSubscriber<>(actual, accumulator, initialValue);
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		return super.scanUnsafe(key);
	}

	static final class ReduceSeedSubscriber<T, R> extends Operators.BaseFluxToMonoOperator<T, R>  {

		final BiFunction<R, ? super T, R> accumulator;

		@Nullable R seed;

		boolean done;

		ReduceSeedSubscriber(CoreSubscriber<? super R> actual,
				BiFunction<R, ? super T, R> accumulator,
				R seed) {
			super(actual);
			this.accumulator = accumulator;
			this.seed = seed;
		}

		@Override
		public @Nullable Object scanUnsafe(Attr key) {
			if (key == Attr.TERMINATED) return done;
			if (key == Attr.CANCELLED) return !done && seed == null;

			return super.scanUnsafe(key);
		}

		@Override
		public void cancel() {
			s.cancel();

			final R seed;
			synchronized (this) {
				seed = this.seed;
				this.seed = null;
			}

			if (seed == null) {
				return;
			}

			Operators.onDiscard(seed, actual.currentContext());
		}

		@Override
		public void onNext(T t) {
			final R v;
			final R accumulated;

			try {
				synchronized (this) {
					v = this.seed;
					if (v != null) {
						accumulated = Objects.requireNonNull(accumulator.apply(v, t),
								"The accumulator returned a null value");
						this.seed = accumulated;
						return;
					}
				}

				// the actual seed is null, meaning cancelled, new state have to be
				// discarded as well
				Operators.onDiscard(t, actual.currentContext());
			}
			catch (Throwable e) {
				onError(Operators.onOperatorError(this.s, e, t, actual.currentContext()));
			}
		}

		@Override
		public void onError(Throwable t) {
			if (done) {
				Operators.onErrorDropped(t, actual.currentContext());
				return;
			}
			done = true;

			final R seed;
			synchronized (this) {
				seed = this.seed;
				this.seed = null;
			}

			if (seed == null) {
				Operators.onErrorDropped(t, actual.currentContext());
				return;
			}

			Operators.onDiscard(seed, actual.currentContext());

			actual.onError(t);
		}

		@Override
		public void onComplete() {
			if (done) {
				return;
			}
			done = true;

			completePossiblyEmpty();
		}

		@Override
		@Nullable R accumulatedValue() {
			final R seed;
			synchronized (this) {
				seed = this.seed;
				this.seed = null;
			}
			return seed;
		}
	}
}

/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.jspecify.annotations.Nullable;
import reactor.core.CoreSubscriber;
import reactor.core.Fuseable;

/**
 * @see <a href="https://github.com/reactor/reactive-streams-commons">Reactive-Streams-Commons</a>
 */
final class MonoHasElement<T> extends InternalMonoOperator<T, Boolean> implements Fuseable {

	MonoHasElement(Mono<? extends T> source) {
		super(source);
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;

		return super.scanUnsafe(key);
	}

	@Override
	public CoreSubscriber<? super T> subscribeOrReturn(CoreSubscriber<? super Boolean> actual) {
		return new HasElementSubscriber<>(actual);
	}

	static final class HasElementSubscriber<T>
			extends Operators.BaseFluxToMonoOperator<T, Boolean> {

		boolean done;

		HasElementSubscriber(CoreSubscriber<? super Boolean> actual) {
			super(actual);
		}

		@Override
		public @Nullable Object scanUnsafe(Attr key) {
			if (key == Attr.TERMINATED) return done;

			return super.scanUnsafe(key);
		}

		@Override
		public void onNext(T t) {
			if (done) {
				Operators.onNextDropped(t, currentContext());
				return;
			}

			this.done = true;

			Operators.onDiscard(t, currentContext());

			this.actual.onNext(true);
			this.actual.onComplete();
		}

		@Override
		public void onError(Throwable t) {
			if (done) {
				Operators.onErrorDropped(t, currentContext());
				return;
			}

			this.done = true;

			this.actual.onError(t);
		}

		@Override
		public void onComplete() {
			if (done) {
				return;
			}

			this.done = true;

			completePossiblyEmpty();
		}

		@Override
		Boolean accumulatedValue() {
			return false;
		}
	}
}

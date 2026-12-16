/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.Objects;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Publisher;

import reactor.core.CorePublisher;
import reactor.core.CoreSubscriber;
import reactor.core.Scannable;

/**
 * Emits a single item at most from the source.
 *
 * @param <T> the value type
 *
 * @see <a href="https://github.com/reactor/reactive-streams-commons">Reactive-Streams-Commons</a>
 */
final class MonoFromPublisher<T> extends Mono<T> implements Scannable,
                                                            OptimizableOperator<T, T> {

	final Publisher<? extends T> source;

	final @Nullable OptimizableOperator<?, T> optimizableOperator;

	MonoFromPublisher(Publisher<? extends T> source) {
		this.source = Objects.requireNonNull(source, "publisher");
		if (source instanceof OptimizableOperator) {
			@SuppressWarnings("unchecked")
			OptimizableOperator<?, T> optimSource = (OptimizableOperator<?, T>) source;
			this.optimizableOperator = optimSource;
		}
		else {
			this.optimizableOperator = null;
		}
	}

	@Override
	@SuppressWarnings("unchecked")
	public void subscribe(CoreSubscriber<? super T> actual) {
		try {
			CoreSubscriber<? super T> subscriber = subscribeOrReturn(actual);
			if (subscriber == null) {
				return;
			}
			subscriber = Operators.restoreContextOnSubscriberIfPublisherNonInternal(source, subscriber);
			source.subscribe(subscriber);
		}
		catch (Throwable e) {
			Operators.error(actual, Operators.onOperatorError(e, actual.currentContext()));
			return;
		}
	}

	@Override
	public CoreSubscriber<? super T> subscribeOrReturn(CoreSubscriber<? super T> actual) throws Throwable {
		return new MonoNext.NextSubscriber<>(actual);
	}

	@Override
	public CorePublisher<? extends T> source() {
		return this;
	}

	@Override
	public @Nullable OptimizableOperator<?, ? extends T> nextOptimizableSource() {
		return optimizableOperator;
	}

	@Override
	public @Nullable Object scanUnsafe(Scannable.Attr key) {
		if (key == Scannable.Attr.PARENT) {
			return source;
		}
		if (key == Scannable.Attr.RUN_STYLE) {
		    return Attr.RunStyle.SYNC;
		}
		if (key == InternalProducerAttr.INSTANCE) {
			return true;
		}
		return null;
	}
}

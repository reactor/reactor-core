/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.jspecify.annotations.Nullable;
import reactor.core.CoreSubscriber;
import reactor.core.Exceptions;

import java.time.Duration;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.Callable;

/**
 * Emits a single item from the source wrapped into an Optional, emits
 * an empty Optional instead for empty source.
 *
 * @param <T> the value type
 * @see <a href="https://github.com/reactor/reactive-streams-commons">Reactive-Streams-Commons</a>
 */
final class MonoSingleOptionalCallable<T> extends Mono<Optional<T>>
		implements Callable<Optional<T>>, SourceProducer<Optional<T>> {

	final Callable<? extends T> callable;

	MonoSingleOptionalCallable(Callable<? extends T> source) {
		this.callable = Objects.requireNonNull(source, "source");
	}

	@Override
	public void subscribe(CoreSubscriber<? super Optional<T>> actual) {
		Operators.MonoInnerProducerBase<Optional<T>>
				sds = new Operators.MonoInnerProducerBase<>(actual);

		actual.onSubscribe(sds);

		if (sds.isCancelled()) {
			return;
		}

		try {
			T t = callable.call();
			sds.complete(Optional.ofNullable(t));
		}
		catch (Throwable e) {
			actual.onError(Operators.onOperatorError(e, actual.currentContext()));
		}

	}

	@Override
	public Optional<T> block() {
		//duration is ignored below
		return block(Duration.ZERO);
	}

	@Override
	public Optional<T> block(Duration m) {
		final T v;

		try {
			 v = callable.call();
		}
		catch (Throwable e) {
			throw Exceptions.propagate(e);
		}

		return Optional.ofNullable(v);
	}

	@Override
	public Optional<T> call() throws Exception {
		final T v = callable.call();

		return Optional.ofNullable(v);
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		return SourceProducer.super.scanUnsafe(key);
	}
}

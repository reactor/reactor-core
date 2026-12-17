/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Supplier;

import org.jspecify.annotations.Nullable;
import reactor.core.CoreSubscriber;
import reactor.core.Exceptions;
import reactor.core.Fuseable;

/**
 * Emits a lazily generated {@link Throwable} instance to Subscribers, via a {@link Supplier}.
 *
 * @param <T> the value type
 * @see <a href="https://github.com/reactor/reactive-streams-commons">Reactive-Streams-Commons</a>
 */
final class MonoErrorSupplied<T> extends Mono<T> implements Fuseable.ScalarCallable<T>, SourceProducer<T> {

	final Supplier<? extends Throwable> errorSupplier;

	MonoErrorSupplied(Supplier<? extends Throwable> errorSupplier) {
		this.errorSupplier = Objects.requireNonNull(errorSupplier, "errorSupplier");
	}

	@Override
	public T block(Duration m) {
		Throwable error = Objects.requireNonNull(errorSupplier.get(), "the errorSupplier returned null");
		throw Exceptions.propagate(error);
	}

	@Override
	public T block() {
		Throwable error = Objects.requireNonNull(errorSupplier.get(), "the errorSupplier returned null");
		throw Exceptions.propagate(error);
	}

	@Override
	public void subscribe(CoreSubscriber<? super T> actual) {
		Throwable error = Objects.requireNonNull(errorSupplier.get(), "the errorSupplier returned null");
		Operators.error(actual, error);
	}

	@Override
	public T call() throws Exception {
		Throwable error = Objects.requireNonNull(errorSupplier.get(), "the errorSupplier returned null");
		if(error instanceof Exception){
			throw ((Exception) error);
		}
		throw Exceptions.propagate(error);
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		return SourceProducer.super.scanUnsafe(key);
	}
}

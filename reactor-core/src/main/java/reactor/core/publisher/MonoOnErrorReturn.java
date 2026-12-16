/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.function.Predicate;

import org.jspecify.annotations.Nullable;
import reactor.core.CoreSubscriber;

/**
 * See {@link FluxOnErrorReturn}.
 *
 * @author Simon Baslé
 */
final class MonoOnErrorReturn<T> extends InternalMonoOperator<T, T> {

	final @Nullable Predicate<? super Throwable> resumableErrorPredicate;

	final @Nullable T fallbackValue;

	MonoOnErrorReturn(Mono<? extends T> source, @Nullable Predicate<? super Throwable> predicate, @Nullable T value) {
		super(source);
		resumableErrorPredicate = predicate;
		fallbackValue = value;
	}

	@Override
	public CoreSubscriber<? super T> subscribeOrReturn(CoreSubscriber<? super T> actual) {
		return new FluxOnErrorReturn.ReturnSubscriber<>(actual, resumableErrorPredicate, fallbackValue, false);
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		return super.scanUnsafe(key);
	}
}

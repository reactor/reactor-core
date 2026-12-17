/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.util.context.Context;

/**
 * @author Stephane Maldini
 */
final class MonoToCompletableFuture<T> extends CompletableFuture<@Nullable T> implements CoreSubscriber<T> {

	final AtomicReference<@Nullable Subscription> ref = new AtomicReference<>();
	final boolean cancelSourceOnNext;

	MonoToCompletableFuture(boolean sourceCanEmitMoreThanOnce) {
		this.cancelSourceOnNext = sourceCanEmitMoreThanOnce;
	}

	@Override
	public boolean cancel(boolean mayInterruptIfRunning) {
		boolean cancelled = super.cancel(mayInterruptIfRunning);
		if (cancelled) {
			Subscription s = ref.getAndSet(null);
			if (s != null) {
				s.cancel();
			}
		}
		return cancelled;
	}

	@Override
	public void onSubscribe(Subscription s) {
		if (Operators.validate(ref.getAndSet(s), s)) {
			s.request(Long.MAX_VALUE);
		}
		else {
			s.cancel();
		}
	}

	@Override
	public void onNext(T t) {
		Subscription s = ref.getAndSet(null);
		if (s != null) {
			complete(t);
			if (cancelSourceOnNext) {
				s.cancel();
			}
		}
		else {
			Operators.onNextDropped(t, currentContext());
		}
	}

	@Override
	public void onError(Throwable t) {
		if (ref.getAndSet(null) != null) {
			completeExceptionally(t);
		}
	}

	@Override
	public void onComplete() {
		if (ref.getAndSet(null) != null) {
			complete(null);
		}
	}

	@Override
	public Context currentContext() {
		return Context.empty();
	}
}

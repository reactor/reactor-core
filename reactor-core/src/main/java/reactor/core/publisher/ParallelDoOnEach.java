/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.LongConsumer;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.Fuseable;
import reactor.core.Scannable;
import reactor.util.context.Context;

/**
 * Execute a Consumer in each 'rail' for the current element passing through.
 *
 * @param <T> the value type
 */
final class ParallelDoOnEach<T> extends ParallelFlux<T> implements Scannable {

	final ParallelFlux<T> source;

	final @Nullable BiConsumer<Context, ? super T>         onNext;
	final @Nullable BiConsumer<Context, ? super Throwable> onError;
	final @Nullable Consumer<Context>                      onComplete;

	ParallelDoOnEach(
			ParallelFlux<T> source,
			@Nullable BiConsumer<Context, ? super T> onNext,
			@Nullable BiConsumer<Context, ? super Throwable> onError,
			@Nullable Consumer<Context> onComplete
	) {
		this.source = ParallelFlux.from(source);

		this.onNext = onNext;
		this.onError = onError;
		this.onComplete = onComplete;
	}

	@Override
	@SuppressWarnings("unchecked")
	public void subscribe(CoreSubscriber<? super T>[] subscribers) {
		if (!validate(subscribers)) {
			return;
		}

		int n = subscribers.length;

		CoreSubscriber<? super T>[] parents = new CoreSubscriber[n];

		boolean conditional = subscribers[0] instanceof Fuseable.ConditionalSubscriber;

		for (int i = 0; i < n; i++) {
			CoreSubscriber<? super T> subscriber = subscribers[i];
			SignalPeek<T> signalPeek = new DoOnEachSignalPeek(subscriber.currentContext());

			if (conditional) {
				parents[i] = new FluxPeekFuseable.PeekConditionalSubscriber<>(
						(Fuseable.ConditionalSubscriber<T>) subscriber, signalPeek);
			}
			else {
				parents[i] = new FluxPeek.PeekSubscriber<>(subscriber, signalPeek);
			}
		}

		source.subscribe(parents);
	}

	@Override
	public int parallelism() {
		return source.parallelism();
	}

	@Override
	public int getPrefetch() {
		return source.getPrefetch();
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.PARENT) return source;
		if (key == Attr.PREFETCH) return getPrefetch();
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		if (key == InternalProducerAttr.INSTANCE) return true;

		return null;
	}

	private class DoOnEachSignalPeek implements SignalPeek<T> {

		@Nullable Consumer<? super T> onNextCall;

		@Nullable Consumer<? super Throwable> onErrorCall;

		@Nullable Runnable onCompleteCall;

		public DoOnEachSignalPeek(Context ctx) {
			onNextCall = onNext != null ? v -> onNext.accept(ctx, v) : null;
			onErrorCall = onError != null ? e -> onError.accept(ctx, e) : null;
			onCompleteCall = onComplete != null ? () -> onComplete.accept(ctx) : null;
		}

		@Override
		public @Nullable Consumer<? super Subscription> onSubscribeCall() {
			return null;
		}

		@Override
		public @Nullable Consumer<? super T> onNextCall() {
			return onNextCall;
		}

		@Override
		public @Nullable Consumer<? super Throwable> onErrorCall() {
			return onErrorCall;
		}

		@Override
		public @Nullable Runnable onCompleteCall() {
			return onCompleteCall;
		}

		@Override
		public @Nullable Runnable onAfterTerminateCall() {
			return null;
		}

		@Override
		public @Nullable LongConsumer onRequestCall() {
			return null;
		}

		@Override
		public @Nullable Runnable onCancelCall() {
			return null;
		}

		@Override
		public @Nullable Object scanUnsafe(Attr key) {
			return null;
		}
	}
}

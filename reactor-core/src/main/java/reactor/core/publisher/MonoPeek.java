/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.function.Consumer;
import java.util.function.LongConsumer;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.Fuseable.ConditionalSubscriber;
import reactor.core.publisher.FluxPeekFuseable.PeekConditionalSubscriber;

/**
 * Peeks out values that make a filter function return false.
 *
 * @param <T> the value type
 * @see <a href="https://github.com/reactor/reactive-streams-commons">Reactive-Streams-Commons</a>
 */
final class MonoPeek<T> extends InternalMonoOperator<T, T> implements SignalPeek<T> {

	final @Nullable Consumer<? super Subscription> onSubscribeCall;

	final @Nullable Consumer<? super T> onNextCall;

	final @Nullable LongConsumer onRequestCall;

	final @Nullable Runnable onCancelCall;

	MonoPeek(Mono<? extends T> source,
			@Nullable Consumer<? super Subscription> onSubscribeCall,
			@Nullable Consumer<? super T> onNextCall,
			@Nullable LongConsumer onRequestCall,
			@Nullable Runnable onCancelCall) {
		super(source);
		this.onSubscribeCall = onSubscribeCall;
		this.onNextCall = onNextCall;
		this.onRequestCall = onRequestCall;
		this.onCancelCall = onCancelCall;
	}

	@Override
	@SuppressWarnings("unchecked")
	public CoreSubscriber<? super T> subscribeOrReturn(CoreSubscriber<? super T> actual) {
		if (actual instanceof ConditionalSubscriber) {
			return new PeekConditionalSubscriber<>(
					(ConditionalSubscriber<? super T>) actual, this);
		}
		return new FluxPeek.PeekSubscriber<>(actual, this);
	}

	@Override
	public @Nullable Consumer<? super Subscription> onSubscribeCall() {
		return onSubscribeCall;
	}

	@Override
	public @Nullable Consumer<? super T> onNextCall() {
		return onNextCall;
	}

	@Override
	public @Nullable Consumer<? super Throwable> onErrorCall() {
		return null;
	}

	@Override
	public @Nullable Runnable onCompleteCall() {
		return null;
	}

	@Override
	public @Nullable Runnable onAfterTerminateCall() {
		return null;
	}

	@Override
	public @Nullable LongConsumer onRequestCall() {
		return onRequestCall;
	}

	@Override
	public @Nullable Runnable onCancelCall() {
		return onCancelCall;
	}

	@Override
	public @Nullable Object scanUnsafe(Attr key) {
		if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
		return super.scanUnsafe(key);
	}
}

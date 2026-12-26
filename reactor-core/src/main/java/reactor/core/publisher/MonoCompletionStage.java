/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.Objects;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.function.BiFunction;

import io.micrometer.context.ContextSnapshot;
import org.jspecify.annotations.Nullable;
import reactor.core.CoreSubscriber;
import reactor.core.Exceptions;
import reactor.core.Scannable;
import reactor.util.context.Context;

/**
 * Emits the value or error produced by the wrapped CompletionStage.
 * <p>
 * Note that if Subscribers cancel their subscriptions, the CompletionStage
 * is not cancelled.
 *
 * @param <T> the value type
 */
final class MonoCompletionStage<T> extends Mono<T>
        implements Scannable {

    final CompletionStage<? extends @Nullable T> future;
    final boolean suppressCancellation;

    MonoCompletionStage(CompletionStage<? extends @Nullable T> future, boolean suppressCancellation) {
        this.future = Objects.requireNonNull(future, "future");
        this.suppressCancellation = suppressCancellation;
    }

    @Override
    public void subscribe(CoreSubscriber<? super T> actual) {
        CoreSubscriber<? super T> wrapped = Operators.restoreContextOnSubscriberIfAutoCPEnabled(this, actual);
        wrapped.onSubscribe(new MonoCompletionStageSubscription<>(
                wrapped, future, suppressCancellation));
    }

    @Override
    public @Nullable Object scanUnsafe(Attr key) {
        if (key == Attr.RUN_STYLE) return Attr.RunStyle.ASYNC;
        if (key == InternalProducerAttr.INSTANCE) return true;
        return null;
    }

    static class MonoCompletionStageSubscription<T> implements InnerProducer<T>,
                                                               BiFunction<@Nullable T, @Nullable Throwable, @Nullable Void> {

        final CoreSubscriber<? super T> actual;
        final CompletionStage<? extends @Nullable T> future;
        final boolean suppressCancellation;

        volatile int requestedOnce;
        @SuppressWarnings("rawtypes")
        static final AtomicIntegerFieldUpdater<MonoCompletionStageSubscription> REQUESTED_ONCE =
                AtomicIntegerFieldUpdater.newUpdater(MonoCompletionStageSubscription.class, "requestedOnce");

        volatile boolean cancelled;

        MonoCompletionStageSubscription(CoreSubscriber<? super T> actual,
                CompletionStage<? extends @Nullable T> future, boolean suppressCancellation) {
            this.actual = actual;
            this.future = future;
            this.suppressCancellation = suppressCancellation;
        }

        @Override
        public CoreSubscriber<? super T> actual() {
            return this.actual;
        }

        @Override
        public @Nullable Void apply(@Nullable T value, @Nullable Throwable e) {
            final CoreSubscriber<? super T> actual = this.actual;

            if (this.cancelled) {
                //nobody is interested in the Mono anymore, don't risk dropping errors
                final Context ctx = actual.currentContext();
                if (e == null || e instanceof CancellationException) {
                    //we discard any potential value and ignore Future cancellations
                    Operators.onDiscard(value, ctx);
                }
                else {
                    //we make sure we keep _some_ track of a Future failure AFTER the Mono cancellation
                    Operators.onErrorDropped(e, ctx);
                    //and we discard any potential value just in case both e and v are not null
                    Operators.onDiscard(value, ctx);
                }

                return null;
            }

            try {
                if (e instanceof CompletionException) {
                    actual.onError(e.getCause());
                }
                else if (e != null) {
                    actual.onError(e);
                }
                else if (value != null) {
                    actual.onNext(value);
                    actual.onComplete();
                }
                else {
                    actual.onComplete();
                }
            }
            catch (Throwable e1) {
                Operators.onErrorDropped(e1, actual.currentContext());
                throw Exceptions.bubble(e1);
            }
            return null;
        }

        @Override
        public void request(long n) {
            if (this.cancelled) {
                return;
            }

            if (this.requestedOnce == 1 || !REQUESTED_ONCE.compareAndSet(this, 0 , 1)) {
                return;
            }

            future.handle(this);
        }

        @Override
        public void cancel() {
            this.cancelled = true;

            final CompletionStage<? extends @Nullable T> future = this.future;
            if (!suppressCancellation && future instanceof Future) {
	            try {
                    //noinspection unchecked
		            ((Future<?>) future).cancel(true);
	            }
				catch (Throwable t) {
		            Operators.onErrorDropped(t, this.actual.currentContext());
	            }
            }
        }
    }
}

/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscription;

import reactor.core.CoreSubscriber;

/**
 * Executes the runnable whenever a Subscriber subscribes to this Mono.
 */
final class MonoRunnable<T> extends Mono<T> implements Callable<Void>, SourceProducer<T>  {

    final Runnable run;
    
    MonoRunnable(Runnable run) {
        this.run = Objects.requireNonNull(run, "run");
    }

    @Override
    public void subscribe(CoreSubscriber<? super T> actual) {
        MonoRunnableEagerSubscription s = new MonoRunnableEagerSubscription();
        actual.onSubscribe(s);
        if (s.isCancelled()) {
            return;
        }

        try {
            run.run();
            actual.onComplete();
        } catch (Throwable ex) {
            actual.onError(Operators.onOperatorError(ex, actual.currentContext()));
        }
    }
	@Override
	public @Nullable T block(Duration m) {
        run.run();
        return null;
    }

	@Override
	public @Nullable T block() {
        run.run();
        return null;
    }

	@Override
	public @Nullable Void call() throws Exception {
        run.run();
        return null;
    }

    @Override
    public @Nullable Object scanUnsafe(Attr key) {
        if (key == Attr.RUN_STYLE) return Attr.RunStyle.SYNC;
        return SourceProducer.super.scanUnsafe(key);
    }

    static final class MonoRunnableEagerSubscription extends AtomicBoolean implements Subscription {

        @Override
        public void request(long n) {
            //NO-OP
        }

        @Override
        public void cancel() {
            set(true);
        }

        public boolean isCancelled() {
            return get();
        }

    }
}

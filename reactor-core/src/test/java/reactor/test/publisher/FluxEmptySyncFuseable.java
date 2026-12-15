/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.test.publisher;


import org.jspecify.annotations.Nullable;
import reactor.core.CoreSubscriber;
import reactor.core.Fuseable;
import reactor.core.publisher.Flux;

/**
 * @author Stephane Maldini
 */
final class FluxEmptySyncFuseable<T> extends Flux<T> implements Fuseable {

	@Override
	public void subscribe(CoreSubscriber<? super T> actual) {
		actual.onSubscribe(new SynchronousSubscription<T>() {
			@Override
			public @Nullable T poll() {
				return null;
			}

			@Override
			public int size() {
				return 0;
			}

			@Override
			public boolean isEmpty() {
				return true;
			}

			@Override
			public void clear() {

			}

			@Override
			public void request(long n) {

			}

			@Override
			public void cancel() {

			}
		});
		actual.onComplete();
	}
}

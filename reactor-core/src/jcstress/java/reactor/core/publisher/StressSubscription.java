/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLongFieldUpdater;

import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;

public class StressSubscription<T> implements Subscription {

	final CoreSubscriber<? super T> actual;

	volatile long requested;

	@SuppressWarnings("rawtypes")
	static final AtomicLongFieldUpdater<StressSubscription> REQUESTED =
		AtomicLongFieldUpdater.newUpdater(StressSubscription.class, "requested");

	public final AtomicInteger requestsCount = new AtomicInteger();
	public final AtomicBoolean cancelled = new AtomicBoolean();

	public StressSubscription(CoreSubscriber<? super T> actual) {
		this.actual = actual;
	}

	@Override
	public void request(long n) {
		requestsCount.incrementAndGet();
		Operators.addCap(REQUESTED, this, n);
	}

	@Override
	public void cancel() {
		cancelled.set(true);
	}
}

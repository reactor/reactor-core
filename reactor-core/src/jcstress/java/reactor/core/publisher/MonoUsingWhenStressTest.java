/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.concurrent.atomic.AtomicIntegerArray;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.LLLL_Result;
import reactor.core.CoreSubscriber;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;

public abstract class MonoUsingWhenStressTest {

	//SENT, DERIVED, CLOSED, CANCELLED, VALUE OBSERVED
	@JCStressTest
	@Outcome(id = {"1, 0, 1, 0"}, expect = ACCEPTABLE, desc = "released")
	@Outcome(id = {"0, 0, 0, 0"}, expect = ACCEPTABLE, desc = "not delivered")
	@Outcome(id = {"1, 1, 0, 1000"}, expect = ACCEPTABLE, desc = "delivered and completed")
	@State
	public static class CancelCloseToResourceEmission {

		final AtomicIntegerArray producedAndTerminatedOrCleaned = new AtomicIntegerArray(3);
		StressSubscription<? super AtomicIntegerArray> resourceSink;

		final Mono<Long> mono = Mono.usingWhen(
			new Mono<AtomicIntegerArray>() {
				@Override
				public void subscribe(CoreSubscriber<? super AtomicIntegerArray> actual) {
					resourceSink = new StressSubscription<>(actual);
					actual.onSubscribe(resourceSink);
				}
			},
			it -> {
				it.incrementAndGet(0);
				return Mono.empty();
			},
			it -> Mono.fromRunnable(() -> it.incrementAndGet(1)),
			(it, error) -> Mono.fromRunnable(() -> it.incrementAndGet(1)),
			it -> Mono.fromRunnable(() -> it.incrementAndGet(2))
		);

		final StressSubscriber<Long> valueSubscriber = new StressSubscriber<>(100);

		{
			mono.subscribe(valueSubscriber);
		}

		@Actor
		public void emit() {
			if (resourceSink.cancelled.get()) {
				return;
			}

			resourceSink.actual.onNext(producedAndTerminatedOrCleaned);
			resourceSink.actual.onComplete();
		}

		@Actor
		public void cancel() {
			valueSubscriber.cancel();
		}

		@Arbiter
		public void arbiter(LLLL_Result result) {
			result.r1 = producedAndTerminatedOrCleaned.get(0);
			result.r2 = producedAndTerminatedOrCleaned.get(1);
			result.r3 = producedAndTerminatedOrCleaned.get(2);
			result.r4 = valueSubscriber.onNextCalls.get() +
				valueSubscriber.onErrorCalls.get() * 100 +
				valueSubscriber.onCompleteCalls.get() * 1000;
		}
	}
}

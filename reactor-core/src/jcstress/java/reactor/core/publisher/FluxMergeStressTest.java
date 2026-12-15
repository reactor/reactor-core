/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.concurrent.atomic.AtomicReference;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.II_Result;
import org.reactivestreams.Publisher;
import org.reactivestreams.Subscriber;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

public abstract class FluxMergeStressTest {

	@JCStressTest
	@Outcome(id = {"1, 0"}, expect = ACCEPTABLE, desc = "onError shortCircuited onComplete")
	@Outcome(id = {"0, 1"}, expect = FORBIDDEN, desc = "onComplete shortcircuited onError")
	@State
	public static class MergeCompleteErrorStressTest {

		final AtomicReference<Subscriber<? super Integer>> actual1 = new AtomicReference<>();
		final AtomicReference<Subscriber<? super Integer>> actual2 = new AtomicReference<>();

		final StressSubscriber<Integer> subscriber = new StressSubscriber<Integer>(1L);

		{
			final Flux<Integer> merged = Flux.merge((Publisher<Integer>) actual1::set, (Publisher<Integer>) actual2::set);
			merged.subscribe(subscriber);
		}

		@Actor
		public void completeOne() {
			actual1.get().onComplete();
		}

		@Actor
		public void errorTwo() {
			actual2.get().onError(new IllegalStateException("boom"));
		}

		@Arbiter
		public void arbiter(II_Result r) {
			r.r1 = subscriber.onErrorCalls.get();
			r.r2 = subscriber.onCompleteCalls.get();
		}
	}

}
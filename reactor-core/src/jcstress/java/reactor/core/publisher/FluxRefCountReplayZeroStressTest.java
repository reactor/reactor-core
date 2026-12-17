/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.IIIII_Result;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

// replay(0) keeps the terminal signal of the source. Two subscribers arrive at the same time
// after the source completed: both receive the completion, and refCount does not subscribe
// to the source again for them.
//
// Results: values of subscriber 1, values of subscriber 2, completions of subscriber 1,
// completions of subscriber 2, source runs.
public abstract class FluxRefCountReplayZeroStressTest {

	@JCStressTest
	@Outcome(id = {"0, 0, 1, 1, 1"}, expect = ACCEPTABLE, desc = "both subscribers received the completion, the source ran once")
	@Outcome(expect = FORBIDDEN, desc = "a subscriber did not complete, or the source ran again")
	@State
	public static class RefCountStressTest {

		final AtomicInteger runs = new AtomicInteger();
		final Flux<Integer> shared = Flux.defer(() -> Flux.just(runs.incrementAndGet()))
		                                 .replay(0)
		                                 .refCount();

		final StressSubscriber<Integer> subscriber1 = new StressSubscriber<>();
		final StressSubscriber<Integer> subscriber2 = new StressSubscriber<>();

		{
			shared.subscribe(new StressSubscriber<>());
		}

		@Actor
		public void subscribe1() {
			shared.subscribe(subscriber1);
		}

		@Actor
		public void subscribe2() {
			shared.subscribe(subscriber2);
		}

		@Arbiter
		public void arbiter(IIIII_Result r) {
			r.r1 = subscriber1.onNextCalls.get();
			r.r2 = subscriber2.onNextCalls.get();
			r.r3 = subscriber1.onCompleteCalls.get();
			r.r4 = subscriber2.onCompleteCalls.get();
			r.r5 = runs.get();
		}
	}

	@JCStressTest
	@Outcome(id = {"0, 0, 1, 1, 1"}, expect = ACCEPTABLE, desc = "both subscribers received the completion, the source ran once")
	@Outcome(expect = FORBIDDEN, desc = "a subscriber did not complete, or the source ran again")
	@State
	public static class RefCountGraceStressTest {

		final AtomicInteger runs = new AtomicInteger();
		final Flux<Integer> shared = Flux.defer(() -> Flux.just(runs.incrementAndGet()))
		                                 .replay(0)
		                                 .refCount(1, Duration.ofSeconds(1));

		final StressSubscriber<Integer> subscriber1 = new StressSubscriber<>();
		final StressSubscriber<Integer> subscriber2 = new StressSubscriber<>();

		{
			shared.subscribe(new StressSubscriber<>());
		}

		@Actor
		public void subscribe1() {
			shared.subscribe(subscriber1);
		}

		@Actor
		public void subscribe2() {
			shared.subscribe(subscriber2);
		}

		@Arbiter
		public void arbiter(IIIII_Result r) {
			r.r1 = subscriber1.onNextCalls.get();
			r.r2 = subscriber2.onNextCalls.get();
			r.r3 = subscriber1.onCompleteCalls.get();
			r.r4 = subscriber2.onCompleteCalls.get();
			r.r5 = runs.get();
		}
	}
}

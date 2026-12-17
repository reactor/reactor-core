/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.II_Result;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

// Subscribers of publish().autoConnect() that arrive while the source terminates. autoConnect
// never connects again, so every subscriber must receive the terminal signal.
public abstract class FluxPublishAutoConnectStressTest {

	// A subscriber arrives while the source of publish().autoConnect() completes.
	@JCStressTest
	@Outcome(id = {"1, 1"}, expect = ACCEPTABLE, desc = "both subscribers completed")
	@Outcome(expect = FORBIDDEN, desc = "a subscriber did not complete")
	@State
	public static class AutoConnectSubscribeAndCompleteStressTest {

		final Sinks.Many<Integer> sink = Sinks.many().unicast().onBackpressureBuffer();
		final Flux<Integer> shared = sink.asFlux().publish().autoConnect();

		final StressSubscriber<Integer> first = new StressSubscriber<>();
		final StressSubscriber<Integer> late = new StressSubscriber<>();

		{
			shared.subscribe(first);
		}

		@Actor
		public void complete() {
			sink.tryEmitComplete();
		}

		@Actor
		public void subscribe() {
			shared.subscribe(late);
		}

		@Arbiter
		public void arbiter(II_Result r) {
			r.r1 = first.onCompleteCalls.get();
			r.r2 = late.onCompleteCalls.get();
		}
	}

	// The only subscriber of publish().autoConnect() cancelled. Another one arrives
	// while the source completes.
	@JCStressTest
	@Outcome(id = {"0, 1"}, expect = ACCEPTABLE, desc = "the late subscriber completed")
	@Outcome(expect = FORBIDDEN, desc = "the late subscriber did not complete")
	@State
	public static class AutoConnectSubscribeAndCompleteAfterCancelStressTest {

		final Sinks.Many<Integer> sink = Sinks.many().unicast().onBackpressureBuffer();
		final Flux<Integer> shared = sink.asFlux().publish().autoConnect();

		final StressSubscriber<Integer> first = new StressSubscriber<>();
		final StressSubscriber<Integer> late = new StressSubscriber<>();

		{
			shared.subscribe(first);
			first.cancel();
		}

		@Actor
		public void complete() {
			sink.tryEmitComplete();
		}

		@Actor
		public void subscribe() {
			shared.subscribe(late);
		}

		@Arbiter
		public void arbiter(II_Result r) {
			r.r1 = first.onCompleteCalls.get();
			r.r2 = late.onCompleteCalls.get();
		}
	}
}

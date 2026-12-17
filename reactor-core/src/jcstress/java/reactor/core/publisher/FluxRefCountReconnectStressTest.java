/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.IIIII_Result;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE_INTERESTING;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

// The shared source completed one run. Two subscribers arrive at the same time, and
// refCount connects the source again. Each run emits a single value.
//
// publish() attaches a subscriber before refCount counts it, and nothing tells refCount
// which connection the subscriber joined. A subscriber that arrives as a run completes
// can therefore receive only that completion while refCount connects the source again
// for it. No subscriber may be left without a terminal signal.
//
// Results: values of subscriber 1, values of subscriber 2, completions of subscriber 1,
// completions of subscriber 2, source runs including the first one.
public abstract class FluxRefCountReconnectStressTest {

	public abstract static class BaseStressTest {

		final AtomicInteger runs = new AtomicInteger();
		final Flux<Integer> shared;

		final StressSubscriber<Integer> subscriber1 = new StressSubscriber<>();
		final StressSubscriber<Integer> subscriber2 = new StressSubscriber<>();

		BaseStressTest(Function<Flux<Integer>, Flux<Integer>> source,
				Function<ConnectableFlux<Integer>, Flux<Integer>> refCount) {
			this.shared = refCount.apply(
					source.apply(Flux.defer(() -> Flux.just(runs.incrementAndGet())))
					      .publish());
			shared.subscribe(new StressSubscriber<>());
		}

		void results(IIIII_Result r) {
			r.r1 = subscriber1.onNextCalls.get();
			r.r2 = subscriber2.onNextCalls.get();
			r.r3 = subscriber1.onCompleteCalls.get();
			r.r4 = subscriber2.onCompleteCalls.get();
			r.r5 = runs.get();
		}
	}

	@JCStressTest
	@Outcome(id = {"1, 1, 1, 1, 2", "1, 1, 1, 1, 3"}, expect = ACCEPTABLE, desc = "both subscribers received a run")
	@Outcome(id = {"0, 1, 1, 1, 2", "1, 0, 1, 1, 2"}, expect = ACCEPTABLE, desc = "a subscriber arrived as a run completed and received its completion")
	@Outcome(id = {"0, 1, 1, 1, 3", "1, 0, 1, 1, 3"}, expect = ACCEPTABLE_INTERESTING, desc = "documented limit: a subscriber arrived as a run completed, received only its completion, and the source ran again for nobody")
	@Outcome(expect = FORBIDDEN, desc = "a subscriber did not terminate, or other")
	@State
	public static class SyncFusedStressTest extends BaseStressTest {

		public SyncFusedStressTest() {
			super(Function.identity(), ConnectableFlux::refCount);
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
			results(r);
		}
	}

	@JCStressTest
	@Outcome(id = {"1, 1, 1, 1, 2", "1, 1, 1, 1, 3"}, expect = ACCEPTABLE, desc = "both subscribers received a run")
	@Outcome(id = {"0, 1, 1, 1, 2", "1, 0, 1, 1, 2"}, expect = ACCEPTABLE, desc = "a subscriber arrived as a run completed and received its completion")
	@Outcome(id = {"0, 1, 1, 1, 3", "1, 0, 1, 1, 3"}, expect = ACCEPTABLE_INTERESTING, desc = "documented limit: a subscriber arrived as a run completed, received only its completion, and the source ran again for nobody")
	@Outcome(expect = FORBIDDEN, desc = "a subscriber did not terminate, or other")
	@State
	public static class NotFusedStressTest extends BaseStressTest {

		public NotFusedStressTest() {
			super(Flux::hide, ConnectableFlux::refCount);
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
			results(r);
		}
	}

	@JCStressTest
	@Outcome(id = {"1, 1, 1, 1, 2", "1, 1, 1, 1, 3"}, expect = ACCEPTABLE, desc = "both subscribers received a run")
	@Outcome(id = {"0, 1, 1, 1, 2", "1, 0, 1, 1, 2"}, expect = ACCEPTABLE, desc = "a subscriber arrived as a run completed and received its completion")
	@Outcome(id = {"0, 1, 1, 1, 3", "1, 0, 1, 1, 3"}, expect = ACCEPTABLE_INTERESTING, desc = "documented limit: a subscriber arrived as a run completed, received only its completion, and the source ran again for nobody")
	@Outcome(expect = FORBIDDEN, desc = "a subscriber did not terminate, or other")
	@State
	public static class GraceSyncFusedStressTest extends BaseStressTest {

		public GraceSyncFusedStressTest() {
			super(Function.identity(), p -> p.refCount(1, Duration.ofSeconds(1)));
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
			results(r);
		}
	}

	@JCStressTest
	@Outcome(id = {"1, 1, 1, 1, 2", "1, 1, 1, 1, 3"}, expect = ACCEPTABLE, desc = "both subscribers received a run")
	@Outcome(id = {"0, 1, 1, 1, 2", "1, 0, 1, 1, 2"}, expect = ACCEPTABLE, desc = "a subscriber arrived as a run completed and received its completion")
	@Outcome(id = {"0, 1, 1, 1, 3", "1, 0, 1, 1, 3"}, expect = ACCEPTABLE_INTERESTING, desc = "documented limit: a subscriber arrived as a run completed, received only its completion, and the source ran again for nobody")
	@Outcome(expect = FORBIDDEN, desc = "a subscriber did not terminate, or other")
	@State
	public static class GraceNotFusedStressTest extends BaseStressTest {

		public GraceNotFusedStressTest() {
			super(Flux::hide, p -> p.refCount(1, Duration.ofSeconds(1)));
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
			results(r);
		}
	}
}

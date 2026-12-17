/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.time.Duration;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.L_Result;
import reactor.core.scheduler.Schedulers;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;
import static org.openjdk.jcstress.annotations.Expect.FORBIDDEN;

// A fused subscriber (publishOn) subscribes to a time-bound replay sink while two elements
// are emitted. It receives every element emitted after it subscribed, in order and once,
// and an element emitted before it subscribed only while that element is within maxAge.
//
// Result: the values the subscriber received, separated by spaces, or "none".
public abstract class SinkManyReplayTimeoutStressTest {

	static String values(StressSubscriber<Integer> subscriber) {
		if (subscriber.receivedValues.isEmpty()) {
			return "none";
		}
		StringBuilder sb = new StringBuilder();
		for (Integer value : subscriber.receivedValues) {
			if (sb.length() > 0) {
				sb.append(' ');
			}
			sb.append(value);
		}
		return sb.toString();
	}

	@JCStressTest
	@Outcome(id = {"1 2", "2", "none"}, expect = ACCEPTABLE, desc = "the elements emitted after the subscription")
	@Outcome(expect = FORBIDDEN, desc = "an element emitted after the subscription is missing, or one was received twice")
	@State
	public static class ZeroMaxAgeStressTest {

		final Sinks.Many<Integer> sink = Sinks.many().replay().limit(Duration.ZERO);

		final StressSubscriber<Integer> subscriber = new StressSubscriber<>();

		@Actor
		public void subscribe() {
			sink.asFlux().publishOn(Schedulers.immediate()).subscribe(subscriber);
		}

		@Actor
		public void emit() {
			sink.tryEmitNext(1);
			sink.tryEmitNext(2);
		}

		@Arbiter
		public void arbiter(L_Result r) {
			r.r1 = values(subscriber);
		}
	}

	@JCStressTest
	@Outcome(id = {"1 2"}, expect = ACCEPTABLE, desc = "every element, replayed or live")
	@Outcome(expect = FORBIDDEN, desc = "an element is missing or was received twice")
	@State
	public static class LongMaxAgeStressTest {

		final Sinks.Many<Integer> sink = Sinks.many().replay().limit(Duration.ofMinutes(1));

		final StressSubscriber<Integer> subscriber = new StressSubscriber<>();

		@Actor
		public void subscribe() {
			sink.asFlux().publishOn(Schedulers.immediate()).subscribe(subscriber);
		}

		@Actor
		public void emit() {
			sink.tryEmitNext(1);
			sink.tryEmitNext(2);
		}

		@Arbiter
		public void arbiter(L_Result r) {
			r.r1 = values(subscriber);
		}
	}
}

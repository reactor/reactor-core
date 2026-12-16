/*
 * Copyright and licensing information for this source code can be found in
 * the NOTICE and LICENSE files distributed with this project.
 */

package reactor.core.publisher;

import java.util.concurrent.atomic.AtomicLongFieldUpdater;
import java.util.function.LongConsumer;

import org.openjdk.jcstress.annotations.Actor;
import org.openjdk.jcstress.annotations.Arbiter;
import org.openjdk.jcstress.annotations.JCStressTest;
import org.openjdk.jcstress.annotations.Outcome;
import org.openjdk.jcstress.annotations.State;
import org.openjdk.jcstress.infra.results.J_Result;
import org.reactivestreams.Subscription;

import static org.openjdk.jcstress.annotations.Expect.ACCEPTABLE;

public abstract class FluxCreateStressTest {

	@JCStressTest
	@Outcome(id = {"4"}, expect = ACCEPTABLE, desc = "demand delivered")
	@State
	public static class RequestAndOnRequestStressTest implements LongConsumer {

		FluxSink<? super Integer> sink;

		Subscription s;

		volatile long observedDemand;
		static final AtomicLongFieldUpdater<RequestAndOnRequestStressTest> OBSERVED_DEMAND
				= AtomicLongFieldUpdater.newUpdater(RequestAndOnRequestStressTest.class, "observedDemand");

		{
			Flux.<Integer>create(sink -> this.sink = sink)
			    .subscribe(new BaseSubscriber<Integer>() {
				@Override
				protected void hookOnSubscribe(Subscription subscription) {
					RequestAndOnRequestStressTest.this.s = subscription;
				}
			});
		}

		@Override
		public void accept(long value) {
			Operators.addCap(OBSERVED_DEMAND, this, value);
		}

		@Actor
		public void request() {
			s.request(1);
			s.request(1);
			s.request(1);
			s.request(1);
		}

		@Actor
		public void setOnRequestConsumer() {
			sink.onRequest(this);
		}


		@Arbiter
		public void artiber(J_Result r) {
			r.r1 = observedDemand;
		}
	}
}
